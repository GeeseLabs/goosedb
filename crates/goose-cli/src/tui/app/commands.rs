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
use crate::tui::app::BackendRequest;
use crate::tui::app::FocusPane;
use crate::tui::app::InspectorTab;
use crate::tui::app::Modal;
use crate::tui::app::ScriptQueueItem;
use crate::tui::app::StatusKind;
use crate::tui::app::WorkbenchApp;
use crate::tui::explore::DEFAULT_GROUP_COUNT_LIMIT;
use crate::tui::explore::FILTER_OPS;
use crate::tui::explore::FilterOp;
use crate::tui::theme::ThemeKind;
use crate::tui::transcript::TurnBody;

struct SqlDispatchOptions {
    table_pattern: Option<String>,
    plan_only: bool,
    force_expanded: bool,
    allow_meta: bool,
    is_context_switch: bool,
    trailing_output: Option<String>,
}

/// Splits a script into structured commands and SQL statements to run one after another.
fn script_items(script: &str, plan_only: bool) -> Vec<ScriptQueueItem> {
    split_script_entries(script)
        .into_iter()
        .filter_map(|entry| match entry {
            ScriptEntry::Meta(text) => Some(ScriptQueueItem::Meta { text, plan_only }),
            ScriptEntry::Sql { range, expanded } => {
                let sql = script[range].trim();
                (!sql.is_empty()).then(|| ScriptQueueItem::Sql {
                    sql: sql.to_owned(),
                    expanded,
                    plan_only,
                })
            }
        })
        .collect()
}

/// Whether executing `spec` with `value` mutates external state, connections, files, or session
/// context and must therefore be blocked in plan-only (`F6`) mode.
fn is_side_effecting_in_plan_only(spec: &registry::CommandSpec, value: &str) -> bool {
    match spec.id {
        CommandId::Use | CommandId::Once | CommandId::Cd | CommandId::Quit | CommandId::Clear => {
            true
        }
        CommandId::Connect | CommandId::Output | CommandId::Perf => !value.is_empty(),
        CommandId::Workspace => {
            !value.is_empty()
                && !value
                    .split_whitespace()
                    .next()
                    .is_some_and(|sub| sub.eq_ignore_ascii_case("show"))
        }
        CommandId::Config => value
            .split_whitespace()
            .next()
            .is_some_and(|sub| sub.eq_ignore_ascii_case("export")),
        CommandId::Set => value
            .split_once(|c: char| c == '=' || c.is_whitespace())
            .is_some_and(|(key, _)| {
                registry::lookup_setting(key.trim())
                    .is_some_and(|s| matches!(s.key, "history_file" | "history_size"))
            }),
        CommandId::History => value.eq_ignore_ascii_case("clear"),
        _ => false,
    }
}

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
        let entries = script_items(trimmed, plan_only);
        let is_single_quit = matches!(
            entries.as_slice(),
            [ScriptQueueItem::Meta { text, .. }]
                if registry::lookup_command(&registry::parse(text).0)
                    .is_some_and(|spec| spec.id == CommandId::Quit)
        );
        let persistable = !is_single_quit
            && history::should_persist_history(&raw)
            && entries.iter().all(|item| match item {
                ScriptQueueItem::Meta { text, .. } => history::should_persist_history(text),
                ScriptQueueItem::Sql { sql, .. } => history::should_persist_history(sql),
                ScriptQueueItem::PopDepth => true,
            });
        if persistable {
            self.history.add(trimmed);
        }
        let submitted = trimmed.to_owned();
        self.editor.clear();
        if let Some(prompt) = ai::parse_ai_prompt(&submitted) {
            self.handle_ai_prompt(&submitted, prompt, now_ns);
            return;
        }
        let has_inline_meta = entries.iter().any(|item| match item {
            ScriptQueueItem::Sql { sql, .. } => crate::repl::lexer::split_workbench_statements(sql)
                .iter()
                .any(|stmt| crate::repl::lexer::looks_like_inline_meta(stmt.sql)),
            _ => false,
        });
        if entries.iter().any(ScriptQueueItem::is_meta) || has_inline_meta {
            if entries.len() != 1 || has_inline_meta {
                self.push_meta_error(
                    &submitted,
                    "Run dot-commands separately from SQL statements",
                );
                return;
            }
            let Some(ScriptQueueItem::Meta { text, plan_only }) = entries.into_iter().next() else {
                unreachable!();
            };
            self.handle_meta_command(&text, plan_only, now_ns);
            if self.status != StatusKind::Error && !self.script_queue.is_empty() {
                self.pump_script_queue(now_ns);
            }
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
            let hint = ai::usage_or_setup_hint_for(self.ctx(), configured);
            self.transcript
                .push_completed(submitted.to_owned(), TurnBody::Message(hint));
            self.status = StatusKind::Ready;
            self.status_detail = "Ready".to_owned();
            return;
        }
        if configured.is_none() && ai::configured_ai_cmd(self.ctx()).is_none() {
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
        } else if self.theme_kind == ThemeKind::Mono && crate::repl::color_enabled(self.ctx()) {
            self.theme_kind = ThemeKind::StudioDark;
        }
    }

    fn handle_meta_command(&mut self, text: &str, plan_only: bool, now_ns: u64) {
        let quiet_script = self.script_depth() > 0 && !self.session.settings.echo;
        let echo_text =
            if quiet_script || (self.script_depth() > 0 && !history::safe_to_echo_sql(text)) {
                ""
            } else {
                text
            };
        let (command, value) = registry::parse(text);
        let parsed_spec = registry::lookup_command(&command);
        if plan_only
            && let Some(spec) = parsed_spec
            && is_side_effecting_in_plan_only(spec, value)
        {
            self.push_meta_error(
                echo_text,
                format!("{} cannot run in plan-only mode (F6)", spec.name),
            );
            return;
        }
        let is_context_switch = parsed_spec
            .is_some_and(|spec| matches!(spec.id, CommandId::Use | CommandId::Workspace));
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
                self.status = StatusKind::Ready;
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
                self.pending_connect = true;
                self.pending_context_switch = true;
                self.pending_requests.push(BackendRequest::Connect { args });
            }
            MetaPlan::RunSql {
                sql,
                table_pattern,
                trailing_output,
            } => {
                // Read-only bare `.workspace` / `.settings` print workspace state rather than SQL;
                // reject trailing statements so F6 plan-only mode cannot be bypassed.
                let is_meta_sql = registry::is_meta(&sql);
                if is_meta_sql && crate::repl::lexer::split_workbench_statements(&sql).len() > 1 {
                    self.push_meta_error(
                        echo_text,
                        "Meta-command cannot be combined with additional SQL statements",
                    );
                    return;
                }
                let meta_plan_only = plan_only && !is_meta_sql;
                self.dispatch_sql_with_echo(
                    echo_text,
                    &sql,
                    SqlDispatchOptions {
                        table_pattern,
                        plan_only: meta_plan_only,
                        force_expanded: false,
                        allow_meta: is_meta_sql,
                        is_context_switch,
                        trailing_output,
                    },
                    now_ns,
                );
            }
            MetaPlan::ReadScript { path, display_arg } => {
                if self.script_depth() >= MAX_READ_DEPTH {
                    self.push_meta_error(
                        echo_text,
                        format!(".read nesting depth exceeded (max {MAX_READ_DEPTH})"),
                    );
                    self.clear_script_state();
                    return;
                }
                match read_script(&path) {
                    Ok(script) => {
                        let items = script_items(&script, plan_only);
                        if !quiet_script {
                            self.transcript.push_completed(
                                echo_text.to_owned(),
                                TurnBody::Message(format!("Reading {display_arg}")),
                            );
                        }
                        self.status = StatusKind::Ready;
                        self.script_failed.push(false);
                        self.script_queue.push_front(ScriptQueueItem::PopDepth);
                        for item in items.into_iter().rev() {
                            self.script_queue.push_front(item);
                        }
                    }
                    Err(err) => {
                        self.push_meta_error(echo_text, err.to_string());
                        self.clear_script_state();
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

    pub(crate) fn dispatch_sql(
        &mut self,
        sql: &str,
        table_pattern: Option<String>,
        plan_only: bool,
        now_ns: u64,
    ) {
        self.dispatch_sql_with_echo(
            sql,
            sql,
            SqlDispatchOptions {
                table_pattern,
                plan_only,
                force_expanded: false,
                allow_meta: false,
                is_context_switch: false,
                trailing_output: None,
            },
            now_ns,
        );
    }

    pub(crate) fn pump_script_queue(&mut self, now_ns: u64) {
        while !self.has_inflight_request() && !self.should_quit {
            let Some(item) = self.script_queue.pop_front() else {
                self.clear_script_state();
                return;
            };
            match item {
                ScriptQueueItem::PopDepth => {
                    let frame_failed = self.script_failed.pop().unwrap_or(false);
                    if frame_failed && !self.script_queue.is_empty() {
                        self.clear_script_state();
                        return;
                    }
                }
                ScriptQueueItem::Meta { text, plan_only } => {
                    self.handle_meta_command(&text, plan_only, now_ns);
                    if self.status == StatusKind::Error {
                        self.clear_script_state();
                        return;
                    }
                }
                ScriptQueueItem::Sql {
                    sql,
                    expanded,
                    plan_only,
                } => {
                    // Entries of the editor itself show like any other submission.
                    let echo = if self.script_depth() == 0
                        || (self.session.settings.echo && history::safe_to_echo_sql(&sql))
                    {
                        sql.as_str()
                    } else {
                        ""
                    };
                    self.dispatch_sql_with_echo(
                        echo,
                        &sql,
                        SqlDispatchOptions {
                            table_pattern: None,
                            plan_only,
                            force_expanded: expanded,
                            allow_meta: false,
                            is_context_switch: false,
                            trailing_output: None,
                        },
                        now_ns,
                    );
                }
            }
        }
    }

    fn dispatch_sql_with_echo(
        &mut self,
        echo: &str,
        sql: &str,
        opts: SqlDispatchOptions,
        now_ns: u64,
    ) {
        if self.has_inflight_request() {
            self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
            return;
        }
        let SqlDispatchOptions {
            table_pattern,
            plan_only,
            force_expanded,
            allow_meta,
            is_context_switch,
            trailing_output,
        } = opts;
        self.pending_meta_suffix = trailing_output;
        let statements = crate::repl::lexer::split_workbench_statements(sql);
        self.pending_context_switch = is_context_switch
            || statements.iter().any(|stmt| {
                crate::workspace::is_use_statement(stmt.sql)
                    || (!allow_meta && crate::repl::lexer::looks_like_inline_meta(stmt.sql))
            });
        self.pending_force_expanded =
            force_expanded || statements.last().is_some_and(|stmt| stmt.expanded);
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
            allow_meta,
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

    pub(crate) fn open_column_filter_modal(&mut self) -> bool {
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

    pub(crate) fn apply_column_filter(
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

    pub(crate) fn explore_quick_match(&mut self, now_ns: u64) {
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

    pub(crate) fn explore_cycle_sort(&mut self, col_idx: usize, now_ns: u64) {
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

    pub(crate) fn explore_group_count(&mut self, now_ns: u64) {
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

    pub(crate) fn explore_cycle_nulls(&mut self, now_ns: u64) {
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

    pub(crate) fn explore_toggle_summarize(&mut self, now_ns: u64) {
        if !self.ensure_explorable_stage(true) {
            return;
        }
        let prev = self.explore.clone();
        self.explore.toggle_summarize();
        self.dispatch_explore_step(prev, now_ns);
    }

    pub(crate) fn explore_undo(&mut self, now_ns: u64) {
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

    pub(crate) fn explore_edit_sql(&mut self) {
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
