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

//! Keyboard, mouse, and bracketed-paste input handlers for the TUI workbench.

use std::sync::Arc;

use crossterm::event::KeyCode;
use crossterm::event::KeyEvent;
use crossterm::event::KeyModifiers;
use crossterm::event::MouseButton;
use crossterm::event::MouseEvent;
use crossterm::event::MouseEventKind;
use ratatui::layout::Rect;

use crate::repl::ident::expand_path;
use crate::repl::lexer::is_complete;
use crate::tui::app::BackendRequest;
use crate::tui::app::EXPORT_FORMATS;
use crate::tui::app::FocusPane;
use crate::tui::app::InspectorTab;
use crate::tui::app::Modal;
use crate::tui::app::StatusKind;
use crate::tui::app::WorkbenchApp;
use crate::tui::catalog::CatalogAction;
use crate::tui::explore::FILTER_OPS;
use crate::tui::grid::GridClick;
use crate::tui::modals::replace_extension;
use crate::tui::transcript::TurnBody;

impl WorkbenchApp {
    pub fn handle_paste(&mut self, text: &str) {
        self.last_interrupt_empty = false;
        match &mut self.modal {
            Some(Modal::HistorySearch { query, selected }) => {
                query.push_str(&text.replace(['\r', '\n'], " "));
                *selected = 0;
            }
            Some(Modal::Export { path, error, .. }) => {
                path.push_str(&text.replace(['\r', '\n'], ""));
                *error = None;
            }
            Some(Modal::ColumnFilter { value, error, .. }) => {
                value.push_str(&text.replace(['\r', '\n'], " "));
                *error = None;
            }
            Some(_) => {}
            None => {
                if self.focus == FocusPane::Catalog && self.catalog.filtering {
                    let mut next = self.catalog.filter.clone();
                    next.push_str(&text.replace(['\r', '\n'], ""));
                    self.catalog.set_filter(next);
                } else {
                    self.focus = FocusPane::Prompt;
                    self.editor.insert_str(text);
                }
            }
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent, now_ns: u64) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);

        // Ctrl+Q always exits immediately without dispatching unsent queued requests.
        if ctrl && matches!(key.code, KeyCode::Char('q' | 'Q')) {
            if self.is_running() || self.pending_refresh {
                self.cancel_requested = true;
            }
            self.pending_requests.clear();
            self.clear_script_state();
            self.should_quit = true;
            return;
        }

        // Ctrl+C cancels running query, closes modal/completion, clears prompt, or double-exits.
        if ctrl && matches!(key.code, KeyCode::Char('c' | 'C')) {
            if self.is_running() || self.pending_refresh {
                let was_running = self.is_running();
                let had_unsent = !self.pending_requests.is_empty();
                self.clear_script_state();
                self.auto_open_inspector = false;
                self.last_interrupt_empty = false;
                if had_unsent {
                    self.pending_requests.clear();
                    self.pending_refresh = false;
                    if was_running {
                        self.live.stop();
                        self.run_started_ns = None;
                        self.pending_force_expanded = false;
                        self.pending_meta_suffix = None;
                        self.pending_connect = false;
                        self.pending_context_switch = false;
                        self.pending_explore_dispatch = false;
                        if let Some(prev) = self.explore_rollback.take() {
                            self.explore = prev;
                        }
                        self.session.once = None;
                        self.status = StatusKind::Cancelled;
                        self.status_detail = "Cancelled".to_owned();
                        self.transcript.finish_running(TurnBody::Cancelled);
                    } else {
                        self.status_detail = "Cancelled".to_owned();
                    }
                } else {
                    self.cancel_requested = true;
                    self.status_detail = "Cancelling…".to_owned();
                }
                return;
            }
            if self.modal.take().is_some() {
                self.last_interrupt_empty = false;
                return;
            }
            if self.editor.dismiss_completion() {
                self.last_interrupt_empty = false;
                return;
            }
            if !self.editor.is_empty() {
                self.editor.clear();
                self.last_interrupt_empty = false;
                self.status_detail = "Cleared prompt (Ctrl+C again to exit)".to_owned();
                return;
            }
            if self.last_interrupt_empty {
                self.should_quit = true;
            } else {
                self.last_interrupt_empty = true;
                self.status_detail = "Press Ctrl+C again or Ctrl+Q to exit".to_owned();
            }
            return;
        }

        self.last_interrupt_empty = false;

        if self.modal.is_some() {
            self.handle_modal_key(key, now_ns);
            return;
        }

        // Global shortcuts.
        match key.code {
            KeyCode::F(1) => {
                self.modal = Some(Modal::Help);
                return;
            }
            KeyCode::F(2) => {
                self.open_inspector(InspectorTab::Results);
                return;
            }
            KeyCode::F(5) => {
                self.submit_editor(false, now_ns);
                return;
            }
            KeyCode::F(6) => {
                self.submit_editor(true, now_ns);
                return;
            }
            KeyCode::F(8) => {
                self.cycle_theme();
                return;
            }
            KeyCode::Char('o' | 'O') if ctrl => {
                self.open_inspector(if self.is_running() {
                    InspectorTab::Profile
                } else {
                    InspectorTab::Results
                });
                return;
            }
            KeyCode::Char('b' | 'B') if ctrl => {
                self.catalog.toggle_visible();
                self.focus = if self.catalog.visible {
                    FocusPane::Catalog
                } else {
                    FocusPane::Prompt
                };
                return;
            }
            KeyCode::Char('r' | 'R') if ctrl => {
                self.modal = Some(Modal::HistorySearch {
                    query: String::new(),
                    selected: 0,
                });
                return;
            }
            KeyCode::Char('s' | 'S') if ctrl => {
                self.open_export_modal();
                return;
            }
            KeyCode::Char('t' | 'T') if ctrl => {
                self.cycle_theme();
                return;
            }
            KeyCode::Char('l' | 'L') if ctrl => {
                self.transcript.clear();
                self.status_detail = "Cleared screen".to_owned();
                return;
            }
            KeyCode::Char('d' | 'D') if ctrl && self.editor.is_empty() && !self.is_running() => {
                self.should_quit = true;
                return;
            }
            KeyCode::PageUp => {
                self.transcript.scroll_up(12);
                return;
            }
            KeyCode::PageDown => {
                self.transcript.scroll_down(12);
                return;
            }
            KeyCode::BackTab => {
                if self.focus == FocusPane::Prompt
                    && let Some(popup) = &mut self.editor.completion
                {
                    popup.prev();
                    return;
                }
                if self.catalog.visible {
                    self.focus = match self.focus {
                        FocusPane::Prompt => FocusPane::Catalog,
                        FocusPane::Catalog => FocusPane::Prompt,
                    };
                }
                return;
            }
            _ => {}
        }

        match self.focus {
            FocusPane::Catalog => self.handle_catalog_key(key, now_ns),
            FocusPane::Prompt => self.handle_prompt_key(key, now_ns),
        }
    }

    pub(crate) fn handle_mouse(&mut self, mouse: MouseEvent, now_ns: u64) {
        let col = mouse.column;
        let row = mouse.row;
        let mut header_sort_col: Option<usize> = None;
        match &mut self.modal {
            Some(Modal::CellInspector { scroll }) => {
                match mouse.kind {
                    MouseEventKind::ScrollUp => *scroll = scroll.saturating_sub(3),
                    MouseEventKind::ScrollDown => *scroll = scroll.saturating_add(3),
                    _ => {}
                }
                return;
            }
            Some(Modal::Inspector { tab }) => {
                match mouse.kind {
                    MouseEventKind::Down(MouseButton::Left) => {
                        if contains(self.hitbox.inspector_tabs, col, row) {
                            let rel_x = col.saturating_sub(self.hitbox.inspector_tabs.x);
                            if rel_x < 18 {
                                *tab = InspectorTab::Results;
                            } else if rel_x < 30 {
                                *tab = InspectorTab::Plan;
                            } else {
                                *tab = InspectorTab::Profile;
                            }
                        } else if contains(self.hitbox.inspector_body, col, row)
                            && *tab == InspectorTab::Results
                        {
                            let rel_x =
                                usize::from(col.saturating_sub(self.hitbox.inspector_body.x));
                            let rel_y =
                                usize::from(row.saturating_sub(self.hitbox.inspector_body.y));
                            let show_types = self.session.settings.render.show_types
                                && self.hitbox.inspector_body.height >= 6;
                            if let GridClick::Header(col_idx) =
                                self.grid.click_at(rel_x, rel_y, show_types)
                            {
                                header_sort_col = Some(col_idx);
                            }
                        }
                    }
                    MouseEventKind::ScrollUp => match tab {
                        InspectorTab::Results => self.grid.move_up(3),
                        InspectorTab::Plan => self.plan.scroll_up(3),
                        InspectorTab::Profile => self.profile.scroll_up(3),
                    },
                    MouseEventKind::ScrollDown => match tab {
                        InspectorTab::Results => self.grid.move_down(3),
                        InspectorTab::Plan => self.plan.scroll_down(3),
                        InspectorTab::Profile => self.profile.scroll_down(3),
                    },
                    _ => {}
                }
                if let Some(col_idx) = header_sort_col {
                    self.explore_cycle_sort(col_idx, now_ns);
                }
                return;
            }
            Some(_) => return,
            None => {}
        }

        match mouse.kind {
            MouseEventKind::Down(MouseButton::Left) => {
                if self.catalog.visible && contains(self.hitbox.catalog, col, row) {
                    self.focus = FocusPane::Catalog;
                    let inner_y = row.saturating_sub(self.hitbox.catalog.y + 1);
                    let offset =
                        usize::from(self.catalog.filtering || !self.catalog.filter.is_empty());
                    if usize::from(inner_y) >= offset {
                        self.catalog.click_row(usize::from(inner_y) - offset);
                    }
                } else if contains(self.hitbox.composer, col, row)
                    || contains(self.hitbox.transcript, col, row)
                {
                    self.focus = FocusPane::Prompt;
                }
            }
            MouseEventKind::ScrollUp => {
                if self.catalog.visible && contains(self.hitbox.catalog, col, row) {
                    self.catalog.scroll_up(3);
                } else if contains(self.hitbox.transcript, col, row) {
                    self.transcript.scroll_up(3);
                }
            }
            MouseEventKind::ScrollDown => {
                if self.catalog.visible && contains(self.hitbox.catalog, col, row) {
                    self.catalog.scroll_down(3);
                } else if contains(self.hitbox.transcript, col, row) {
                    self.transcript.scroll_down(3);
                }
            }
            _ => {}
        }
    }

    fn cycle_theme(&mut self) {
        let color = self.session.settings.editor.color && crate::repl::color_enabled(self.ctx());
        self.theme_kind = self.theme_kind.next(color);
        self.status_detail = format!("Theme: {}", self.theme_kind.name());
    }

    fn open_inspector(&mut self, tab: InspectorTab) {
        self.modal = Some(Modal::Inspector { tab });
    }

    fn open_export_modal(&mut self) {
        if !self.grid.can_export() {
            self.status_detail = "No query result to export".to_owned();
            return;
        }
        self.modal = Some(Modal::Export {
            path: "results.csv".to_owned(),
            format_idx: 0,
            error: None,
        });
    }

    fn handle_modal_key(&mut self, key: KeyEvent, now_ns: u64) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let Some(mut modal) = self.modal.take() else {
            return;
        };
        let keep = match &mut modal {
            Modal::Help => !matches!(
                key.code,
                KeyCode::Esc | KeyCode::Enter | KeyCode::F(1) | KeyCode::Char('q')
            ),
            Modal::Inspector { tab } => match key.code {
                KeyCode::Esc | KeyCode::F(2) | KeyCode::Char('q') => false,
                KeyCode::Char('o' | 'O') if ctrl => false,
                KeyCode::Char('1') => {
                    *tab = InspectorTab::Results;
                    true
                }
                KeyCode::Char('2') => {
                    *tab = InspectorTab::Plan;
                    true
                }
                KeyCode::Char('3') => {
                    *tab = InspectorTab::Profile;
                    true
                }
                KeyCode::Tab | KeyCode::Char(']') => {
                    *tab = tab.next();
                    true
                }
                KeyCode::BackTab | KeyCode::Char('[') => {
                    *tab = tab.prev();
                    true
                }
                KeyCode::Char('e') if !ctrl => {
                    self.explore_edit_sql();
                    return;
                }
                KeyCode::Char('x') if !ctrl => {
                    self.open_export_modal();
                    return;
                }
                KeyCode::Char('s' | 'S') if ctrl => {
                    self.open_export_modal();
                    return;
                }
                _ => {
                    match tab {
                        InspectorTab::Results => match key.code {
                            KeyCode::Up | KeyCode::Char('k') => self.grid.move_up(1),
                            KeyCode::Down | KeyCode::Char('j') => self.grid.move_down(1),
                            KeyCode::Left | KeyCode::Char('h') => self.grid.move_left(),
                            KeyCode::Right | KeyCode::Char('l') => self.grid.move_right(),
                            KeyCode::PageUp => self.grid.move_up(15),
                            KeyCode::PageDown => self.grid.move_down(15),
                            KeyCode::Char('t') | KeyCode::Home => self.grid.jump_top(),
                            KeyCode::Char('G') | KeyCode::End => self.grid.jump_bottom(),
                            KeyCode::Char('0') => self.grid.jump_first_col(),
                            KeyCode::Char('$') => self.grid.jump_last_col(),
                            KeyCode::Char('f') if !ctrl => {
                                if self.open_column_filter_modal() {
                                    return;
                                }
                            }
                            KeyCode::Char('=') if !ctrl => self.explore_quick_match(now_ns),
                            KeyCode::Char('s') if !ctrl => {
                                self.explore_cycle_sort(self.grid.selected_col, now_ns);
                            }
                            KeyCode::Char('g') if !ctrl => self.explore_group_count(now_ns),
                            KeyCode::Char('n') if !ctrl => self.explore_cycle_nulls(now_ns),
                            KeyCode::Char('S') if !ctrl => self.explore_toggle_summarize(now_ns),
                            KeyCode::Char('u') if !ctrl => self.explore_undo(now_ns),
                            KeyCode::Backspace => self.explore_undo(now_ns),
                            KeyCode::Enter | KeyCode::Char(' ')
                                if self.grid.selected_cell().is_some() =>
                            {
                                self.modal = Some(Modal::CellInspector { scroll: 0 });
                                return;
                            }
                            _ => {}
                        },
                        InspectorTab::Plan => match key.code {
                            KeyCode::Up | KeyCode::Char('k') => self.plan.scroll_up(1),
                            KeyCode::Down | KeyCode::Char('j') => self.plan.scroll_down(1),
                            KeyCode::Left | KeyCode::Char('h') => self.plan.scroll_left(4),
                            KeyCode::Right | KeyCode::Char('l') => self.plan.scroll_right(4),
                            KeyCode::PageUp => self.plan.scroll_up(15),
                            KeyCode::PageDown => self.plan.scroll_down(15),
                            KeyCode::Char('g') | KeyCode::Char('t') | KeyCode::Home => {
                                self.plan.scroll_y = 0
                            }
                            _ => {}
                        },
                        InspectorTab::Profile => match key.code {
                            KeyCode::Up | KeyCode::Char('k') => self.profile.scroll_up(1),
                            KeyCode::Down | KeyCode::Char('j') => self.profile.scroll_down(1),
                            KeyCode::PageUp => self.profile.scroll_up(15),
                            KeyCode::PageDown => self.profile.scroll_down(15),
                            KeyCode::Char('g') | KeyCode::Char('t') | KeyCode::Home => {
                                self.profile.scroll = 0
                            }
                            _ => {}
                        },
                    }
                    true
                }
            },
            Modal::CellInspector { scroll } => match key.code {
                KeyCode::Esc | KeyCode::Enter | KeyCode::Char('q' | ' ') => {
                    self.modal = Some(Modal::Inspector {
                        tab: InspectorTab::Results,
                    });
                    return;
                }
                KeyCode::Up | KeyCode::Char('k') => {
                    *scroll = scroll.saturating_sub(1);
                    true
                }
                KeyCode::Down | KeyCode::Char('j') => {
                    *scroll = scroll.saturating_add(1);
                    true
                }
                KeyCode::PageUp => {
                    *scroll = scroll.saturating_sub(10);
                    true
                }
                KeyCode::PageDown => {
                    *scroll = scroll.saturating_add(10);
                    true
                }
                _ => true,
            },
            Modal::HistorySearch { query, selected } => {
                let matches = self.filtered_history(query);
                match key.code {
                    KeyCode::Esc => false,
                    KeyCode::Enter => {
                        if let Some(entry) = matches.get(*selected) {
                            self.editor.set_text(entry);
                            self.focus = FocusPane::Prompt;
                        }
                        false
                    }
                    KeyCode::Up => {
                        *selected = selected.saturating_sub(1);
                        true
                    }
                    KeyCode::Down => {
                        if *selected + 1 < matches.len() {
                            *selected += 1;
                        }
                        true
                    }
                    KeyCode::Backspace => {
                        query.pop();
                        *selected = 0;
                        true
                    }
                    KeyCode::Char(ch) if !ctrl => {
                        query.push(ch);
                        *selected = 0;
                        true
                    }
                    _ => true,
                }
            }
            Modal::Export {
                path,
                format_idx,
                error,
            } => match key.code {
                KeyCode::Esc => false,
                KeyCode::Tab | KeyCode::Right => {
                    *format_idx = (*format_idx + 1) % EXPORT_FORMATS.len();
                    *path = replace_extension(path, EXPORT_FORMATS[*format_idx]);
                    *error = None;
                    true
                }
                KeyCode::BackTab | KeyCode::Left => {
                    *format_idx = (*format_idx + EXPORT_FORMATS.len() - 1) % EXPORT_FORMATS.len();
                    *path = replace_extension(path, EXPORT_FORMATS[*format_idx]);
                    *error = None;
                    true
                }
                KeyCode::Backspace => {
                    path.pop();
                    *error = None;
                    true
                }
                KeyCode::Enter => {
                    let trimmed = path.trim();
                    if trimmed.is_empty() {
                        *error = Some("Output path cannot be empty".to_owned());
                        true
                    } else {
                        let expanded = expand_path(self.ctx(), trimmed);
                        let fmt = EXPORT_FORMATS[*format_idx];
                        match self
                            .grid
                            .export_to(&expanded, fmt, &self.session.settings.render)
                        {
                            Ok(rows) => {
                                let msg = format!(
                                    "Exported {rows} rows ({}) to {}",
                                    fmt.name(),
                                    expanded.display()
                                );
                                self.status_detail = msg.clone();
                                self.transcript.push_notice(msg);
                                false
                            }
                            Err(err) => {
                                *error = Some(err.to_string());
                                true
                            }
                        }
                    }
                }
                KeyCode::Char(ch) if !ctrl => {
                    path.push(ch);
                    *error = None;
                    true
                }
                _ => true,
            },
            Modal::ColumnFilter {
                column,
                kind,
                op_idx,
                value,
                error,
            } => match key.code {
                KeyCode::Esc => {
                    self.modal = Some(Modal::Inspector {
                        tab: InspectorTab::Results,
                    });
                    return;
                }
                KeyCode::Tab | KeyCode::Right => {
                    *op_idx = (*op_idx + 1) % FILTER_OPS.len();
                    *error = None;
                    true
                }
                KeyCode::BackTab | KeyCode::Left => {
                    *op_idx = (*op_idx + FILTER_OPS.len() - 1) % FILTER_OPS.len();
                    *error = None;
                    true
                }
                KeyCode::Char('u') if ctrl => {
                    value.clear();
                    *error = None;
                    true
                }
                KeyCode::Backspace => {
                    value.pop();
                    *error = None;
                    true
                }
                KeyCode::Enter => {
                    match self.apply_column_filter(
                        column.clone(),
                        *kind,
                        *op_idx,
                        value.clone(),
                        now_ns,
                    ) {
                        Ok(()) => return,
                        Err(msg) => {
                            *error = Some(msg);
                            true
                        }
                    }
                }
                KeyCode::Char(ch) if !ctrl => {
                    value.push(ch);
                    *error = None;
                    true
                }
                _ => true,
            },
        };
        if keep {
            self.modal = Some(modal);
        }
    }

    fn handle_catalog_key(&mut self, key: KeyEvent, now_ns: u64) {
        if self.catalog.filtering {
            match key.code {
                KeyCode::Esc => {
                    self.catalog.filtering = false;
                    self.catalog.set_filter(String::new());
                }
                KeyCode::Enter => {
                    self.catalog.filtering = false;
                }
                KeyCode::Backspace => {
                    let mut next = self.catalog.filter.clone();
                    next.pop();
                    self.catalog.set_filter(next);
                }
                KeyCode::Char(ch) if !key.modifiers.contains(KeyModifiers::CONTROL) => {
                    let mut next = self.catalog.filter.clone();
                    next.push(ch);
                    self.catalog.set_filter(next);
                }
                _ => {}
            }
            return;
        }
        match key.code {
            KeyCode::Tab | KeyCode::Esc => self.focus = FocusPane::Prompt,
            KeyCode::Up | KeyCode::Char('k') => self.catalog.move_up(),
            KeyCode::Down | KeyCode::Char('j') => self.catalog.move_down(),
            KeyCode::Right | KeyCode::Char('l') => self.catalog.expand_selected(),
            KeyCode::Left | KeyCode::Char('h') => self.catalog.collapse_selected(),
            KeyCode::Char(' ') => self.catalog.toggle_expand(),
            KeyCode::Char('/') => {
                self.catalog.filtering = true;
            }
            KeyCode::Char('r') => {
                if self.has_inflight_request() {
                    self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
                    return;
                }
                self.pending_refresh = true;
                self.pending_requests.push(BackendRequest::RefreshCatalog);
                self.status_detail = "Refreshing catalog…".to_owned();
            }
            KeyCode::Enter => {
                if let Some(action) = self.catalog.activate_selected() {
                    self.apply_catalog_action(action, now_ns);
                }
            }
            KeyCode::Char('i') => {
                if let Some(action) = self.catalog.insert_selected() {
                    self.apply_catalog_action(action, now_ns);
                }
            }
            KeyCode::Char('d') => {
                if let Some(action) = self.catalog.describe_selected() {
                    self.apply_catalog_action(action, now_ns);
                }
            }
            KeyCode::Char('s') => {
                if let Some(action) = self.catalog.summarize_selected() {
                    self.apply_catalog_action(action, now_ns);
                }
            }
            _ => {}
        }
    }

    fn apply_catalog_action(&mut self, action: CatalogAction, now_ns: u64) {
        self.focus = FocusPane::Prompt;
        match action {
            CatalogAction::InsertText(text) => {
                self.editor.insert_str(&text);
            }
            CatalogAction::PreviewSql(sql) => {
                if self.has_inflight_request() {
                    self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
                    return;
                }
                self.dispatch_sql(&sql, None, false, now_ns);
            }
            CatalogAction::Describe(table) => {
                if self.has_inflight_request() {
                    self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
                    return;
                }
                let sql = format!("DESCRIBE {table};");
                self.dispatch_sql(&sql, None, false, now_ns);
            }
            CatalogAction::Summarize(table) => {
                if self.has_inflight_request() {
                    self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
                    return;
                }
                let sql = format!("SUMMARIZE {table};");
                self.dispatch_sql(&sql, None, false, now_ns);
            }
        }
    }

    fn handle_prompt_key(&mut self, key: KeyEvent, now_ns: u64) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);
        let shift = key.modifiers.contains(KeyModifiers::SHIFT);

        let ctx = Arc::clone(self.ctx());
        if let Some(popup) = &mut self.editor.completion {
            match key.code {
                KeyCode::Esc => {
                    self.editor.dismiss_completion();
                    return;
                }
                KeyCode::Down | KeyCode::Tab => {
                    popup.next();
                    return;
                }
                KeyCode::Up => {
                    popup.prev();
                    return;
                }
                KeyCode::Right if !ctrl && !alt => {
                    if self
                        .editor
                        .accept_completion(&ctx, &self.catalog_snapshot, true)
                    {
                        return;
                    }
                }
                KeyCode::Left if !ctrl && !alt => {
                    if self
                        .editor
                        .step_back_completion(&ctx, &self.catalog_snapshot)
                    {
                        return;
                    }
                    self.editor.dismiss_completion();
                }
                KeyCode::Enter => {
                    if self.editor.completion_is_exact_match() && is_complete(&self.editor.text()) {
                        self.editor.dismiss_completion();
                    } else {
                        self.editor
                            .accept_completion(&ctx, &self.catalog_snapshot, false);
                        return;
                    }
                }
                _ => {}
            }
        }

        match key.code {
            KeyCode::Tab => {
                if self.editor.is_empty() && self.catalog.visible {
                    self.focus = FocusPane::Catalog;
                } else {
                    self.editor.trigger_completion(&ctx, &self.catalog_snapshot);
                    if let Some(popup) = &self.editor.completion
                        && popup.items.len() == 1
                    {
                        self.editor
                            .accept_completion(&ctx, &self.catalog_snapshot, false);
                    }
                }
            }
            KeyCode::Char(' ') if ctrl => {
                self.editor.trigger_completion(&ctx, &self.catalog_snapshot);
            }
            KeyCode::Enter if shift || alt => {
                self.editor.insert_newline();
            }
            KeyCode::Enter if ctrl => {
                self.submit_editor(false, now_ns);
            }
            KeyCode::Enter => {
                let raw = self.editor.text();
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    self.transcript.jump_bottom();
                } else if is_complete(&raw) {
                    self.submit_editor(false, now_ns);
                } else {
                    self.editor.insert_newline();
                }
            }
            KeyCode::Backspace if alt => {
                self.editor.delete_word_backward();
                self.editor
                    .refresh_completion_if_open(&ctx, &self.catalog_snapshot);
            }
            KeyCode::Backspace => {
                self.editor.backspace();
                self.editor
                    .refresh_completion_if_open(&ctx, &self.catalog_snapshot);
            }
            KeyCode::Delete => {
                self.editor.delete_forward();
                self.editor
                    .refresh_completion_if_open(&ctx, &self.catalog_snapshot);
            }
            KeyCode::Left if ctrl || alt => self.editor.move_word_left(),
            KeyCode::Right if ctrl || alt => self.editor.move_word_right(),
            KeyCode::Left => self.editor.move_left(),
            KeyCode::Right => {
                if self.editor.is_at_end()
                    && self
                        .editor
                        .accept_ghost_hint(&self.history, self.session.settings.editor.hints)
                {
                    return;
                }
                self.editor.move_right();
            }
            KeyCode::Up => {
                if self.editor.is_on_first_line() {
                    self.editor.history_prev(&self.history);
                } else {
                    self.editor.move_up();
                }
            }
            KeyCode::Down => {
                if self.editor.is_on_last_line() {
                    self.editor.history_next(&self.history);
                } else {
                    self.editor.move_down();
                }
            }
            KeyCode::Home => self.editor.move_home(),
            KeyCode::End => {
                if self.editor.is_at_end() {
                    if !self
                        .editor
                        .accept_ghost_hint(&self.history, self.session.settings.editor.hints)
                    {
                        self.transcript.jump_bottom();
                    }
                } else {
                    self.editor.move_end();
                }
            }
            KeyCode::Char('a') if ctrl => self.editor.move_home(),
            KeyCode::Char('e') if ctrl => {
                if !self.editor.is_at_end() {
                    self.editor.move_end();
                } else {
                    self.editor
                        .accept_ghost_hint(&self.history, self.session.settings.editor.hints);
                }
            }
            KeyCode::Char('k') if ctrl => self.editor.kill_to_end(),
            KeyCode::Char('u') if ctrl => self.editor.kill_to_start(),
            KeyCode::Char('w') if ctrl => self.editor.delete_word_backward(),
            KeyCode::Char('p') if ctrl => self.editor.history_prev(&self.history),
            KeyCode::Char('n') if ctrl => self.editor.history_next(&self.history),
            KeyCode::Char(ch) if !ctrl && !alt => {
                self.editor.insert_char(ch);
                self.editor
                    .auto_trigger_completion(&ctx, ch, &self.catalog_snapshot);
            }
            _ => {}
        }
    }
}

fn contains(rect: Rect, x: u16, y: u16) -> bool {
    x >= rect.x
        && x < rect.x.saturating_add(rect.width)
        && y >= rect.y
        && y < rect.y.saturating_add(rect.height)
}
