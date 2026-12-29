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

//! Converged meta-command execution, `.read` script queue, and SQL submission for the TUI.

use super::BackendRequest;
use super::FocusPane;
use super::InspectorTab;
use super::Modal;
use super::ScriptQueueItem;
use super::StatusKind;
use super::WorkbenchApp;
use crate::output::GridCellKind;
use crate::repl::MAX_READ_DEPTH;
use crate::repl::MetaPlan;
use crate::repl::ScriptEntry;
use crate::repl::history;
use crate::repl::read_script;
use crate::repl::registry;
use crate::repl::registry::CommandId;
use crate::repl::split_script_entries;
use crate::tui::ai;
use crate::tui::explore::DEFAULT_GROUP_COUNT_LIMIT;
use crate::tui::explore::FILTER_OPS;
use crate::tui::explore::FilterOp;
use crate::tui::theme::ThemeKind;
use crate::tui::transcript::TurnBody;

impl WorkbenchApp {
    pub fn submit_editor(&mut self, plan_only: bool, now_ns: u64) {
        if self.has_inflight_request() {
            self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
            return;
        }
        let raw = self.editor.text();
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return;
        }
        let is_meta = registry::is_meta(trimmed);
        let quit = is_meta
            && registry::lookup_command(&registry::parse(trimmed).0)
                .is_some_and(|spec| spec.id == CommandId::Quit);
        if !quit && history::should_persist_history(&raw) {
            self.history.add(trimmed);
        }
        let submitted = trimmed.to_owned();
        self.editor.clear();
        if is_meta {
            self.handle_meta_command(&submitted, now_ns);
            return;
        }
        if let Some(prompt) = ai::parse_ai_prompt(&submitted) {
            self.handle_ai_prompt(&submitted, prompt, now_ns);
            return;
        }
        self.dispatch_sql(&submitted, None, plan_only, now_ns);
    }

    fn handle_ai_prompt(&mut self, submitted: &str, prompt: &str, now_ns: u64) {
        let configured = self
            .session
            .settings
            .ai_cmd
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if prompt.is_empty() {
            self.transcript.push_completed(
                submitted.to_owned(),
                TurnBody::Message(ai::usage_or_setup_hint_for(configured)),
            );
            self.status = StatusKind::Ready;
            self.status_detail = "Ready".to_owned();
            return;
        }
        if configured.is_none() && ai::configured_ai_cmd().is_none() {
            self.transcript
                .push_completed(submitted.to_owned(), TurnBody::Message(ai::setup_hint()));
            self.status = StatusKind::Ready;
            self.status_detail =
                "Set GOOSE_AI_CMD or [client].ai_cmd to enable ? prompts".to_owned();
            return;
        }
        self.transcript.push_running(submitted.to_owned());
        self.start_running(now_ns, "Generating SQL…");
        self.pending_requests.push(BackendRequest::GenerateSql {
            prompt: prompt.to_owned(),
            catalog: ai::active_catalog_from_label(&self.connection_label),
            snapshot: self.catalog_snapshot.clone(),
        });
    }

    fn push_meta_error(&mut self, text: &str, message: impl Into<String>) {
        self.transcript
            .push_completed(text.to_owned(), TurnBody::Error(message.into()));
        self.status = StatusKind::Error;
        self.status_detail = "Error".to_owned();
    }

    fn sync_theme_from_settings(&mut self) {
        if !self.session.settings.editor.color {
            self.theme_kind = ThemeKind::Mono;
        } else if self.theme_kind == ThemeKind::Mono && crate::repl::color_enabled() {
            self.theme_kind = ThemeKind::StudioDark;
        }
    }

    fn handle_meta_command(&mut self, text: &str, now_ns: u64) {
        let quiet_script = self.script_depth > 0 && !self.session.settings.echo;
        let echo_text =
            if quiet_script || (self.script_depth > 0 && !history::safe_to_echo_sql(text)) {
                ""
            } else {
                text
            };
        let plan = match self.session.plan_meta(text, &mut self.history) {
            Ok(plan) => plan,
            Err(err) => {
                self.push_meta_error(echo_text, err.to_string());
                return;
            }
        };
        match plan {
            MetaPlan::Quit => {
                self.should_quit = true;
            }
            MetaPlan::Clear => {
                self.transcript.clear();
                self.status_detail = "Cleared".to_owned();
            }
            MetaPlan::Connect(None) => {
                self.transcript.push_completed(
                    echo_text.to_owned(),
                    TurnBody::Message(self.connection_label.clone()),
                );
                self.status = StatusKind::Ready;
            }
            MetaPlan::Connect(Some(args)) => {
                self.transcript.push_running(echo_text.to_owned());
                self.start_running(now_ns, "Connecting…");
                self.pending_requests.push(BackendRequest::Connect { args });
            }
            MetaPlan::RunSql {
                sql,
                table_pattern,
                trailing_output,
            } => {
                self.dispatch_sql_with_echo(
                    echo_text,
                    &sql,
                    table_pattern,
                    false,
                    trailing_output,
                    now_ns,
                );
            }
            MetaPlan::ReadScript { path, display_arg } => {
                if self.script_depth >= MAX_READ_DEPTH {
                    self.push_meta_error(
                        echo_text,
                        format!(".read nesting depth exceeded (max {MAX_READ_DEPTH})"),
                    );
                    self.script_queue.clear();
                    self.script_depth = 0;
                    return;
                }
                match read_script(&path) {
                    Ok(script) => {
                        let items: Vec<String> = split_script_entries(&script)
                            .into_iter()
                            .filter_map(|entry| match entry {
                                ScriptEntry::Meta(line) => Some(line),
                                ScriptEntry::Sql { range, expanded } => {
                                    let stmt = script[range].trim();
                                    if stmt.is_empty() {
                                        None
                                    } else if expanded {
                                        Some(format!("{stmt}\\G"))
                                    } else {
                                        Some(stmt.to_owned())
                                    }
                                }
                            })
                            .collect();
                        if !quiet_script {
                            self.transcript.push_completed(
                                echo_text.to_owned(),
                                TurnBody::Message(format!("Reading {display_arg}")),
                            );
                        }
                        self.script_depth += 1;
                        self.script_queue.push_front(ScriptQueueItem::PopDepth);
                        for item in items.into_iter().rev() {
                            self.script_queue.push_front(ScriptQueueItem::Entry(item));
                        }
                        self.pump_script_queue(now_ns);
                    }
                    Err(err) => {
                        self.push_meta_error(echo_text, err.to_string());
                        self.script_queue.clear();
                        self.script_depth = 0;
                    }
                }
            }
            MetaPlan::Print { command, text } => {
                self.sync_theme_from_settings();
                let trimmed = text.trim_end();
                if !trimmed.trim().is_empty() {
                    self.transcript.push_completed(
                        echo_text.to_owned(),
                        TurnBody::Message(trimmed.to_owned()),
                    );
                }
                self.status = StatusKind::Ready;
                self.status_detail = format!("{command} ok");
            }
            MetaPlan::PerfExport { path, no_sql } => {
                if let Some(output) = self
                    .last_output
                    .as_deref()
                    .filter(|out| out.profile.is_some())
                {
                    if let Err(err) = crate::profile::export::operator_report(
                        &path,
                        output,
                        &self.last_sql,
                        no_sql,
                    ) {
                        self.push_meta_error(
                            echo_text,
                            format!(
                                "Could not export profile report '{}': {err}",
                                path.display()
                            ),
                        );
                        return;
                    }
                    self.session.settings.render.profile_export = None;
                    self.session.settings.render.no_sql = false;
                    let msg = format!("Exported profile report: {}", path.display());
                    if !quiet_script {
                        self.transcript
                            .push_completed(echo_text.to_owned(), TurnBody::Message(msg.clone()));
                    }
                    self.status = StatusKind::Ready;
                    self.status_detail = msg;
                } else {
                    self.session.settings.render.no_sql = no_sql;
                    self.session.settings.render.profile_export = Some(path.clone());
                    self.session.settings.profile = true;
                    let msg = format!("Armed profile report export: {}", path.display());
                    if !quiet_script {
                        self.transcript
                            .push_completed(echo_text.to_owned(), TurnBody::Message(msg.clone()));
                    }
                    self.status = StatusKind::Ready;
                    self.status_detail = msg;
                }
            }
            MetaPlan::Updated {
                command,
                value,
                changed_cwd,
            } => {
                self.sync_theme_from_settings();
                if changed_cwd {
                    let cwd = std::env::current_dir().ok();
                    self.cwd = cwd.clone();
                    self.catalog
                        .update(self.catalog_snapshot.clone(), cwd.as_deref());
                }
                if !quiet_script {
                    self.transcript.push_completed(
                        echo_text.to_owned(),
                        TurnBody::Message(if command == ".history" && value.is_empty() {
                            "(no history entries)".to_owned()
                        } else {
                            format!("{command} updated")
                        }),
                    );
                }
                self.status = StatusKind::Ready;
                self.status_detail = format!("{command} ok");
            }
        }
    }

    pub(super) fn dispatch_sql(
        &mut self,
        sql: &str,
        table_pattern: Option<String>,
        plan_only: bool,
        now_ns: u64,
    ) {
        self.dispatch_sql_with_echo(sql, sql, table_pattern, plan_only, None, now_ns);
    }

    pub(super) fn pump_script_queue(&mut self, now_ns: u64) {
        while !self.has_inflight_request() && !self.should_quit {
            let Some(item) = self.script_queue.pop_front() else {
                self.script_depth = 0;
                return;
            };
            match item {
                ScriptQueueItem::PopDepth => {
                    self.script_depth = self.script_depth.saturating_sub(1);
                }
                ScriptQueueItem::Entry(next) => {
                    if registry::is_meta(&next) {
                        self.handle_meta_command(&next, now_ns);
                        if self.status == StatusKind::Error {
                            self.script_queue.clear();
                            self.script_depth = 0;
                            return;
                        }
                    } else {
                        let echo = if self.session.settings.echo && history::safe_to_echo_sql(&next)
                        {
                            next.as_str()
                        } else {
                            ""
                        };
                        self.dispatch_sql_with_echo(echo, &next, None, false, None, now_ns);
                    }
                }
            }
        }
    }

    fn dispatch_sql_with_echo(
        &mut self,
        echo: &str,
        sql: &str,
        table_pattern: Option<String>,
        plan_only: bool,
        trailing_output: Option<String>,
        now_ns: u64,
    ) {
        if self.has_inflight_request() {
            self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
            return;
        }
        self.pending_meta_suffix = trailing_output;
        self.pending_force_expanded = crate::repl::lexer::split_workbench_statements(sql)
            .last()
            .is_some_and(|stmt| stmt.expanded);
        self.transcript.push_running(echo.to_owned());
        self.start_running(
            now_ns,
            if plan_only {
                "Planning…"
            } else {
                "Running…"
            },
        );
        let explain = plan_only || self.session.settings.explain;
        self.pending_requests.push(BackendRequest::Execute {
            sql: sql.to_owned(),
            explain,
            table_pattern,
            plan_only,
        });
    }

    fn start_running(&mut self, now_ns: u64, detail: &str) {
        self.status = StatusKind::Running;
        self.status_detail = detail.to_owned();
        self.run_started_ns = Some(now_ns);
        self.live.start();
    }

    fn ensure_explorable_stage(&mut self, allow_when_summarized: bool) -> bool {
        if self.has_inflight_request() {
            self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
            return false;
        }
        if !self.explore.is_explorable() {
            self.status_detail = "Explore requires a SELECT/FROM/WITH/VALUES query".to_owned();
            return false;
        }
        if !allow_when_summarized && self.explore.is_summarized() {
            self.status_detail = "Press u/Backspace to leave SUMMARIZE first".to_owned();
            return false;
        }
        true
    }

    pub(super) fn open_column_filter_modal(&mut self) -> bool {
        if !self.ensure_explorable_stage(false) {
            return false;
        }
        let Some(col) = self.grid.selected_column().cloned() else {
            return false;
        };
        let (kind, value) = match self.grid.selected_cell() {
            Some((_, cell, _, _)) if cell.kind != GridCellKind::Null => {
                (cell.kind, cell.text.clone())
            }
            _ => (
                if col.numeric {
                    GridCellKind::Number
                } else {
                    GridCellKind::Text
                },
                String::new(),
            ),
        };
        self.modal = Some(Modal::ColumnFilter {
            column: col.name,
            kind,
            op_idx: 0,
            value,
            error: None,
        });
        true
    }

    pub(super) fn apply_column_filter(
        &mut self,
        column: String,
        kind: GridCellKind,
        op_idx: usize,
        value: String,
        now_ns: u64,
    ) -> Result<(), String> {
        let op = FILTER_OPS[op_idx % FILTER_OPS.len()];
        if op == FilterOp::Contains && value.is_empty() {
            return Err("Filter text cannot be empty for ILIKE".to_owned());
        }
        if kind == GridCellKind::Number && op != FilterOp::Contains && value.trim().is_empty() {
            return Err("Numeric filter value cannot be empty".to_owned());
        }
        if !self.ensure_explorable_stage(false) {
            return Err(self.status_detail.clone());
        }
        let prev = self.explore.clone();
        self.explore.push_filter(&column, op, &value, kind);
        self.dispatch_explore_step(prev, now_ns);
        Ok(())
    }

    pub(super) fn explore_quick_match(&mut self, now_ns: u64) {
        if !self.ensure_explorable_stage(false) {
            return;
        }
        let Some((col, cell, _, _)) = self.grid.selected_cell() else {
            return;
        };
        let col_name = col.name.clone();
        let value = cell.text.clone();
        let kind = cell.kind;
        let prev = self.explore.clone();
        self.explore
            .push_filter(&col_name, FilterOp::Eq, &value, kind);
        self.dispatch_explore_step(prev, now_ns);
    }

    pub(super) fn explore_cycle_sort(&mut self, col_idx: usize, now_ns: u64) {
        if !self.ensure_explorable_stage(false) {
            return;
        }
        let Some(col) = self.grid.columns.get(col_idx) else {
            return;
        };
        let col_name = col.name.clone();
        self.grid.selected_col = col_idx;
        let prev = self.explore.clone();
        self.explore.cycle_sort(&col_name);
        self.dispatch_explore_step(prev, now_ns);
    }

    pub(super) fn explore_group_count(&mut self, now_ns: u64) {
        if !self.ensure_explorable_stage(false) {
            return;
        }
        let Some(col_name) = self.grid.selected_column_name().map(str::to_owned) else {
            return;
        };
        let prev = self.explore.clone();
        self.explore
            .push_group_count(&col_name, DEFAULT_GROUP_COUNT_LIMIT);
        self.dispatch_explore_step(prev, now_ns);
    }

    pub(super) fn explore_cycle_nulls(&mut self, now_ns: u64) {
        if !self.ensure_explorable_stage(false) {
            return;
        }
        let Some(col_name) = self.grid.selected_column_name().map(str::to_owned) else {
            return;
        };
        let prev = self.explore.clone();
        self.explore.cycle_null_filter(&col_name);
        self.dispatch_explore_step(prev, now_ns);
    }

    pub(super) fn explore_toggle_summarize(&mut self, now_ns: u64) {
        if !self.ensure_explorable_stage(true) {
            return;
        }
        let prev = self.explore.clone();
        self.explore.toggle_summarize();
        self.dispatch_explore_step(prev, now_ns);
    }

    pub(super) fn explore_undo(&mut self, now_ns: u64) {
        if self.has_inflight_request() {
            self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
            return;
        }
        let prev = self.explore.clone();
        if !self.explore.undo() {
            self.status_detail = "Nothing to undo".to_owned();
            return;
        }
        self.dispatch_explore_step(prev, now_ns);
    }

    pub(super) fn explore_edit_sql(&mut self) {
        let sql = self
            .explore
            .compile_sql()
            .filter(|_| !self.explore.steps.is_empty())
            .unwrap_or_else(|| self.last_sql.clone());
        self.modal = None;
        if !sql.is_empty() {
            self.editor.set_text(&sql);
        }
        self.focus = FocusPane::Prompt;
        self.status_detail = "Loaded SQL into editor".to_owned();
    }

    fn dispatch_explore_step(
        &mut self,
        rollback: crate::tui::explore::ExplorePipeline,
        now_ns: u64,
    ) {
        let Some(sql) = self.explore.compile_sql() else {
            self.explore = rollback;
            self.status_detail = "Could not compile explore SQL".to_owned();
            return;
        };
        self.explore_rollback = Some(rollback);
        self.pending_explore_dispatch = true;
        self.modal = Some(Modal::Inspector {
            tab: InspectorTab::Results,
        });
        self.dispatch_sql(&sql, None, false, now_ns);
    }
}
