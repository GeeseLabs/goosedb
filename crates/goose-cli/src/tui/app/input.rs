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

//! Keyboard and bracketed-paste input handlers for the TUI workbench.

use std::sync::Arc;

use crossterm::event::KeyCode;
use crossterm::event::KeyEvent;
use crossterm::event::KeyModifiers;

use crate::repl::lexer::is_complete;
use crate::tui::app::InspectorTab;
use crate::tui::app::Modal;
use crate::tui::app::StatusKind;
use crate::tui::app::WorkbenchApp;
use crate::tui::transcript::TurnBody;

impl WorkbenchApp {
    pub fn handle_paste(&mut self, text: &str) {
        self.last_interrupt_empty = false;
        self.pending_ctrl_x = false;
        match &mut self.modal {
            Some(Modal::HistorySearch { query, selected }) => {
                query.push_str(&text.replace(['\r', '\n'], " "));
                *selected = 0;
            }
            Some(_) => {}
            None => {
                self.editor.insert_str(text);
            }
        }
    }

    pub fn handle_key(&mut self, key: KeyEvent, now_ns: u64) {
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        let alt = key.modifiers.contains(KeyModifiers::ALT);

        // Ctrl+Q always exits immediately without dispatching unsent queued requests.
        if ctrl && matches!(key.code, KeyCode::Char('q' | 'Q')) {
            self.pending_ctrl_x = false;
            if self.is_running() {
                self.cancel_requested = true;
            }
            self.pending_requests.clear();
            self.clear_script_state();
            self.should_quit = true;
            return;
        }

        // Ctrl+C cancels running query, closes modal/completion, clears prompt, or double-exits.
        if ctrl && matches!(key.code, KeyCode::Char('c' | 'C')) {
            self.pending_ctrl_x = false;
            if self.is_running() {
                let had_unsent = !self.pending_requests.is_empty();
                self.clear_script_state();
                self.last_interrupt_empty = false;
                if had_unsent {
                    self.pending_requests.clear();
                    self.live.stop();
                    self.run_started_ns = None;
                    self.pending_force_expanded = false;
                    self.pending_connect = false;
                    self.pending_context_switch = false;
                    self.session.once = None;
                    self.status = StatusKind::Cancelled;
                    self.status_detail = "Cancelled".to_owned();
                    self.transcript.finish_running(TurnBody::Cancelled);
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
            self.pending_ctrl_x = false;
            self.handle_modal_key(key);
            return;
        }

        // Complete pending `Ctrl+X` chord (`Ctrl+X Ctrl+E` launches `$EDITOR`).
        if std::mem::take(&mut self.pending_ctrl_x) {
            if matches!(key.code, KeyCode::Char('e' | 'E')) && !alt && !self.is_running() {
                self.editor.dismiss_completion();
                self.external_editor_requested = true;
                return;
            }
            if key.code == KeyCode::Esc || (ctrl && matches!(key.code, KeyCode::Char('g' | 'G'))) {
                self.status_detail = "Ready".to_owned();
                return;
            }
            self.status_detail = "Ready".to_owned();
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
            KeyCode::Char('r' | 'R') if ctrl => {
                self.modal = Some(Modal::HistorySearch {
                    query: String::new(),
                    selected: 0,
                });
                return;
            }
            KeyCode::Char('x' | 'X') if ctrl && !self.is_running() => {
                self.pending_ctrl_x = true;
                self.status_detail = "^X- (^E edit in $EDITOR)".to_owned();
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
                if let Some(popup) = &mut self.editor.completion {
                    popup.prev();
                }
                return;
            }
            _ => {}
        }

        self.handle_prompt_key(key, now_ns);
    }

    fn cycle_theme(&mut self) {
        let color = self.session.settings.editor.color && crate::repl::color_enabled(self.ctx());
        self.theme_kind = self.theme_kind.next(color);
        self.status_detail = format!("Theme: {}", self.theme_kind.name());
    }

    fn open_inspector(&mut self, tab: InspectorTab) {
        self.modal = Some(Modal::Inspector { tab });
    }

    fn handle_modal_key(&mut self, key: KeyEvent) {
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
        };
        if keep {
            self.modal = Some(modal);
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
                self.editor.trigger_completion(&ctx, &self.catalog_snapshot);
                if let Some(popup) = &self.editor.completion
                    && popup.items.len() == 1
                {
                    self.editor
                        .accept_completion(&ctx, &self.catalog_snapshot, false);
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
