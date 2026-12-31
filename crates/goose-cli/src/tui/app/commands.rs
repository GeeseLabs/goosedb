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

use crate::repl::MAX_READ_DEPTH;
use crate::repl::MetaPlan;
use crate::repl::ScriptEntry;
use crate::repl::history;
use crate::repl::read_script;
use crate::repl::registry;
use crate::repl::registry::CommandId;
use crate::repl::split_script_entries;
use crate::tui::app::BackendRequest;
use crate::tui::app::ScriptQueueItem;
use crate::tui::app::StatusKind;
use crate::tui::app::WorkbenchApp;
use crate::tui::transcript::TurnBody;

struct SqlDispatchOptions {
    plan_only: bool,
    force_expanded: bool,
    allow_meta: bool,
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
        CommandId::Once | CommandId::Cd | CommandId::Quit | CommandId::Clear => true,
        CommandId::Connect | CommandId::Output => !value.is_empty(),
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
        self.dispatch_sql(&submitted, plan_only, now_ns);
    }

    fn push_meta_error(&mut self, text: &str, message: impl Into<String>) {
        self.transcript
            .push_completed(text.to_owned(), TurnBody::Error(message.into()));
        self.status = StatusKind::Error;
        self.status_detail = "Error".to_owned();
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
        let plan = match self.session.plan_meta(text) {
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
            MetaPlan::Updated { command } => {
                if !quiet_script {
                    self.transcript.push_completed(
                        echo_text.to_owned(),
                        TurnBody::Message(format!("{command} updated")),
                    );
                }
                self.status = StatusKind::Ready;
                self.status_detail = format!("{command} ok");
            }
        }
    }

    pub(crate) fn dispatch_sql(&mut self, sql: &str, plan_only: bool, now_ns: u64) {
        self.dispatch_sql_with_echo(
            sql,
            sql,
            SqlDispatchOptions {
                plan_only,
                force_expanded: false,
                allow_meta: false,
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
                            plan_only,
                            force_expanded: expanded,
                            allow_meta: false,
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
            plan_only,
            force_expanded,
            allow_meta,
        } = opts;
        let statements = crate::repl::lexer::split_workbench_statements(sql);
        self.pending_context_switch = statements.iter().any(|stmt| {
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
}
