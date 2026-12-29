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

//! Interactive TUI workbench driver and line-oriented REPL launcher.

use std::io;
use std::io::IsTerminal;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use asyncband::event::ManualResetEvent;

use super::connection::ConnectCancel;
use super::connection::Connection;
use super::connection::connection_catalog_names;
use super::local::LocalSql;
use super::local::is_read_only_sql_verb;
use super::spawn_blocking_in_context;
use crate::client;
use crate::error::CliError;
use crate::output::QueryOutput;
use crate::repl;
use crate::tui::TuiStartupMode;
use crate::tui::ai::ActiveAiChild;
use crate::tui::ai::active_catalog_from_label;
use crate::tui::ai::run_configured_ai_cmd;

enum WorkerOutcome {
    Intermediate(crate::tui::app::BackendEvent),
    Finished(Connection, crate::tui::app::BackendEvent),
}

struct WorkbenchSqlOpts {
    explain: bool,
    table_pattern: Option<String>,
    plan_only: bool,
}

fn execute_workbench_sql(
    connection: &mut Connection,
    sql: &str,
    opts: WorkbenchSqlOpts,
    cancel: &AtomicBool,
    progress_tx: &std::sync::mpsc::Sender<(goose_dataframe::ExecutionProgressSnapshot, u64)>,
    emit: &mut dyn FnMut(crate::tui::app::BackendEvent),
) -> crate::tui::app::BackendEvent {
    let WorkbenchSqlOpts {
        explain,
        table_pattern,
        plan_only,
    } = opts;
    let run_single = |conn: &mut Connection,
                      stmt: &str,
                      stmt_explain: bool|
     -> exn::Result<Option<(Option<QueryOutput>, String)>, CliError> {
        if cancel.load(Ordering::Acquire) {
            exn::bail!(CliError::interrupted());
        }
        let effective_sql = if plan_only
            && !repl::first_sql_word(stmt).is_some_and(|w| w.eq_ignore_ascii_case("EXPLAIN"))
        {
            format!("EXPLAIN VERBOSE {stmt}")
        } else {
            stmt.to_owned()
        };
        match conn {
            Connection::Local { sql: local, .. } => {
                let mut msg_buf = Vec::new();
                if !plan_only && local.edit_workspace(&effective_sql, &mut msg_buf)? {
                    return Ok(Some((None, String::from_utf8_lossy(&msg_buf).into_owned())));
                }
                if let Some((mut remote, remote_sql)) = local.remote(&effective_sql)? {
                    let tx = progress_tx.clone();
                    let outcome = tokio::runtime::Handle::current().block_on(
                        remote.execute_structured(&remote_sql, cancel, &mut |snap, w, _| {
                            let _ = tx.send((snap.clone(), w));
                        }),
                    )?;
                    local.invalidate_catalog();
                    return match outcome {
                        client::RemoteStructuredOutcome::Output(out) => {
                            Ok(Some((Some(*out), String::new())))
                        }
                        client::RemoteStructuredOutcome::Message(msg) => Ok(Some((None, msg))),
                    };
                }
                let output = local.execute(&effective_sql, stmt_explain, cancel)?;
                Ok(Some((Some(output), String::new())))
            }
            Connection::Remote(cache) => {
                let tx = progress_tx.clone();
                let outcome = tokio::runtime::Handle::current().block_on(
                    cache
                        .remote
                        .execute_structured(&effective_sql, cancel, &mut |snap, w, _| {
                            let _ = tx.send((snap.clone(), w));
                        }),
                )?;
                if matches!(outcome, client::RemoteStructuredOutcome::Message(_))
                    || repl::first_sql_word(&effective_sql).is_some_and(|w| {
                        ["CREATE", "DROP", "ALTER", "CALL"]
                            .iter()
                            .any(|verb| w.eq_ignore_ascii_case(verb))
                    })
                {
                    cache.reset();
                }
                match outcome {
                    client::RemoteStructuredOutcome::Output(out) => {
                        Ok(Some((Some(*out), String::new())))
                    }
                    client::RemoteStructuredOutcome::Message(msg) => Ok(Some((None, msg))),
                }
            }
        }
    };

    let items = repl::lexer::split_workbench_statements(sql);
    let mut catalog_dirty = false;
    let invalidate = |conn: &mut Connection| match conn {
        Connection::Local { sql, .. } => sql.invalidate_catalog(),
        Connection::Remote(cache) => cache.reset(),
    };

    for (idx, item) in items.iter().enumerate() {
        let is_last = idx + 1 == items.len();
        let stmt_explain = if item.is_declaration { false } else { explain };
        let maybe_ddl = item.is_declaration
            || repl::first_sql_word(item.sql).is_some_and(|w| !is_read_only_sql_verb(w));
        match run_single(connection, item.sql, stmt_explain) {
            Ok(Some((Some(out), _))) => {
                if maybe_ddl || out.sink_summary.is_some() {
                    catalog_dirty = true;
                }
                if is_last {
                    if catalog_dirty {
                        invalidate(connection);
                    }
                    let snapshot = catalog_dirty.then(|| connection.catalog());
                    return crate::tui::app::BackendEvent::QueryFinished {
                        sql: item.sql.to_owned(),
                        output: Arc::new(out),
                        table_pattern,
                        plan_only,
                        catalog: snapshot,
                        connection_label: connection.label(),
                        catalogs: connection_catalog_names(connection),
                    };
                }
                emit(crate::tui::app::BackendEvent::StatementOutput {
                    sql: item.sql.to_owned(),
                    output: Arc::new(out),
                    table_pattern: table_pattern.clone(),
                    plan_only,
                    expanded: item.expanded,
                });
            }
            Ok(Some((None, msg))) => {
                catalog_dirty = true;
                if is_last {
                    invalidate(connection);
                    let snapshot = Some(connection.catalog());
                    return crate::tui::app::BackendEvent::Message {
                        text: msg,
                        catalog: snapshot,
                        connection_label: connection.label(),
                        catalogs: connection_catalog_names(connection),
                    };
                }
                if !msg.trim().is_empty() {
                    emit(crate::tui::app::BackendEvent::StatementMessage { text: msg });
                }
            }
            Ok(None) => {
                if item.is_declaration {
                    catalog_dirty = true;
                }
                if is_last {
                    if catalog_dirty {
                        invalidate(connection);
                    }
                    let snapshot = catalog_dirty.then(|| connection.catalog());
                    return crate::tui::app::BackendEvent::Message {
                        text: String::new(),
                        catalog: snapshot,
                        connection_label: connection.label(),
                        catalogs: connection_catalog_names(connection),
                    };
                }
            }
            Err(err) => {
                if catalog_dirty {
                    invalidate(connection);
                    emit(crate::tui::app::BackendEvent::CatalogRefreshed {
                        snapshot: connection.catalog(),
                        connection_label: connection.label(),
                        catalogs: connection_catalog_names(connection),
                    });
                }
                let located = match &item.range {
                    Some(r) => CliError::at_source(err, sql, r.clone(), "SQL"),
                    None => err,
                };
                return crate::tui::app::BackendEvent::SqlError(located);
            }
        }
    }

    crate::tui::app::BackendEvent::Message {
        text: String::new(),
        catalog: None,
        connection_label: connection.label(),
        catalogs: connection_catalog_names(connection),
    }
}

struct ConnectionWorkbenchDriver {
    connection: Option<Connection>,
    last_label: String,
    last_catalogs: Vec<String>,
    last_snapshot: repl::CatalogSnapshot,
    active_local: Option<Arc<LocalSql>>,
    active_ai_child: ActiveAiChild,
    ai_cmd: Option<String>,
    cancel_flag: Arc<AtomicBool>,
    cancel_notify: Arc<ManualResetEvent>,
    done_rx: Option<std::sync::mpsc::Receiver<WorkerOutcome>>,
    progress_rx:
        Option<std::sync::mpsc::Receiver<(goose_dataframe::ExecutionProgressSnapshot, u64)>>,
    pending: std::collections::VecDeque<crate::tui::app::BackendRequest>,
}

impl ConnectionWorkbenchDriver {
    fn new(connection: Connection, ai_cmd: Option<String>) -> Self {
        let last_label = connection.label();
        let last_catalogs = connection_catalog_names(&connection);
        let last_snapshot = connection.catalog();
        Self {
            connection: Some(connection),
            last_label,
            last_catalogs,
            last_snapshot,
            active_local: None,
            active_ai_child: ActiveAiChild::default(),
            ai_cmd,
            cancel_flag: Arc::new(AtomicBool::new(false)),
            cancel_notify: Arc::new(ManualResetEvent::new()),
            done_rx: None,
            progress_rx: None,
            pending: std::collections::VecDeque::new(),
        }
    }
}

impl crate::tui::WorkbenchDriver for ConnectionWorkbenchDriver {
    fn label(&self) -> String {
        self.connection
            .as_ref()
            .map_or_else(|| self.last_label.clone(), Connection::label)
    }

    fn catalogs(&self) -> Vec<String> {
        self.connection
            .as_ref()
            .map_or_else(|| self.last_catalogs.clone(), connection_catalog_names)
    }

    fn catalog_snapshot(&self) -> repl::CatalogSnapshot {
        self.connection
            .as_ref()
            .map_or_else(|| self.last_snapshot.clone(), Connection::catalog)
    }

    fn dispatch(&mut self, request: crate::tui::app::BackendRequest) {
        let Some(mut conn) = self.connection.take() else {
            self.pending.push_back(request);
            return;
        };
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_notify = Arc::new(ManualResetEvent::new());
        let active_ai_child = self.active_ai_child.clone();
        let ai_cmd = self.ai_cmd.clone();
        self.cancel_flag = cancel.clone();
        self.cancel_notify = cancel_notify.clone();
        self.active_local = match &conn {
            Connection::Local { sql, .. } => Some(sql.clone()),
            Connection::Remote(_) => None,
        };
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let (prog_tx, prog_rx) = std::sync::mpsc::channel();
        self.done_rx = Some(done_rx);
        self.progress_rx = Some(prog_rx);

        drop(spawn_blocking_in_context(move || {
            let event = match request {
                crate::tui::app::BackendRequest::Execute {
                    sql,
                    explain,
                    table_pattern,
                    plan_only,
                } => execute_workbench_sql(
                    &mut conn,
                    &sql,
                    WorkbenchSqlOpts {
                        explain,
                        table_pattern,
                        plan_only,
                    },
                    &cancel,
                    &prog_tx,
                    &mut |intermediate| {
                        let _ = done_tx.send(WorkerOutcome::Intermediate(intermediate));
                    },
                ),
                crate::tui::app::BackendRequest::Connect { args } => {
                    match Connection::open(
                        &args,
                        ConnectCancel::Flag {
                            flag: &cancel,
                            notify: &cancel_notify,
                        },
                    ) {
                        Ok(next) => {
                            conn = next;
                            let label = conn.label();
                            let catalogs = connection_catalog_names(&conn);
                            let snap = conn.catalog();
                            crate::tui::app::BackendEvent::Message {
                                text: format!("Connected to {label}"),
                                catalog: Some(snap),
                                connection_label: label,
                                catalogs,
                            }
                        }
                        Err(err) => crate::tui::app::BackendEvent::Error {
                            interrupted: err.is_interrupted(),
                            message: err.to_string(),
                        },
                    }
                }
                crate::tui::app::BackendRequest::RefreshCatalog => {
                    match &mut conn {
                        Connection::Local { sql, .. } => sql.invalidate_catalog(),
                        Connection::Remote(cache) => cache.reset(),
                    }
                    let snap = conn.catalog();
                    let label = conn.label();
                    let catalogs = connection_catalog_names(&conn);
                    crate::tui::app::BackendEvent::CatalogRefreshed {
                        snapshot: snap,
                        connection_label: label,
                        catalogs,
                    }
                }
                crate::tui::app::BackendRequest::GenerateSql {
                    prompt,
                    catalog,
                    snapshot,
                } => match run_configured_ai_cmd(
                    ai_cmd.as_deref(),
                    &prompt,
                    &catalog,
                    &snapshot,
                    &cancel,
                    &active_ai_child,
                ) {
                    Ok(sql) => crate::tui::app::BackendEvent::SqlGenerated { sql },
                    Err(err) => crate::tui::app::BackendEvent::Error {
                        interrupted: err.is_interrupted(),
                        message: err.to_string(),
                    },
                },
            };
            let _ = done_tx.send(WorkerOutcome::Finished(conn, event));
        }));
    }

    fn cancel(&mut self) {
        self.cancel_flag.store(true, Ordering::Release);
        self.cancel_notify.set();
        self.active_ai_child.kill();
        if let Some(local) = &self.active_local {
            local.session.cancel();
        }
    }

    fn poll_events(&mut self) -> Vec<crate::tui::app::BackendEvent> {
        let mut events = Vec::new();
        if let Some(rx) = &self.progress_rx {
            while let Ok((snapshot, requested_workers)) = rx.try_recv() {
                events.push(crate::tui::app::BackendEvent::Progress {
                    snapshot,
                    requested_workers,
                });
            }
        }
        if let Some(rx) = self.done_rx.take() {
            let mut finished = false;
            loop {
                match rx.try_recv() {
                    Ok(WorkerOutcome::Intermediate(ev)) => {
                        if let crate::tui::app::BackendEvent::CatalogRefreshed {
                            snapshot: ref s,
                            connection_label: ref label,
                            catalogs: ref cats,
                        } = ev
                        {
                            self.last_label = label.clone();
                            self.last_catalogs = cats.clone();
                            self.last_snapshot = s.clone();
                        }
                        events.push(ev);
                    }
                    Ok(WorkerOutcome::Finished(conn, ev)) => {
                        self.last_label = conn.label();
                        self.last_catalogs = connection_catalog_names(&conn);
                        if let crate::tui::app::BackendEvent::QueryFinished {
                            catalog: Some(ref s),
                            ..
                        }
                        | crate::tui::app::BackendEvent::Message {
                            catalog: Some(ref s),
                            ..
                        }
                        | crate::tui::app::BackendEvent::CatalogRefreshed {
                            snapshot: ref s,
                            ..
                        } = ev
                        {
                            self.last_snapshot = s.clone();
                        }
                        self.connection = Some(conn);
                        self.active_local = None;
                        self.progress_rx = None;
                        events.push(ev);
                        finished = true;
                        break;
                    }
                    Err(std::sync::mpsc::TryRecvError::Empty) => break,
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        self.active_local = None;
                        self.progress_rx = None;
                        finished = true;
                        break;
                    }
                }
            }
            if finished {
                if let Some(next) = self.pending.pop_front() {
                    self.dispatch(next);
                }
            } else {
                self.done_rx = Some(rx);
            }
        }
        events
    }

    fn poll_live_progress(&self) -> Option<(goose_dataframe::ExecutionProgressSnapshot, u64)> {
        self.active_local
            .as_ref()
            .map(|local| (local.session.progress(), 0))
    }
}

pub(super) fn run_interactive_repl(
    connection: Connection,
    connection_label: &str,
    settings: repl::ReplSettings,
) -> exn::Result<(), CliError> {
    run_interactive_repl_with_startup(
        connection,
        connection_label,
        settings,
        TuiStartupMode::Prompt,
    )
}

pub(super) fn run_interactive_repl_with_startup(
    connection: Connection,
    connection_label: &str,
    settings: repl::ReplSettings,
    startup: TuiStartupMode,
) -> exn::Result<(), CliError> {
    let stdin = io::stdin();
    let tty = stdin.is_terminal() && io::stdout().is_terminal();
    let dumb_term = goose_ir::GlobalContext::current()
        .env_var("TERM")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("dumb"));
    if tty && !dumb_term {
        let mut driver = ConnectionWorkbenchDriver::new(connection, settings.ai_cmd.clone());
        match startup {
            TuiStartupMode::Prompt => crate::tui::run(&mut driver, connection_label, settings),
            mode => crate::tui::run_with_startup(&mut driver, connection_label, settings, mode),
        }
    } else {
        let connection = std::cell::RefCell::new(connection);
        let mut interrupt = repl::Interrupt::new()?;
        repl::run_with_ai_context(
            stdin.lock(),
            io::stdout(),
            settings,
            || {
                let conn = connection.borrow();
                (active_catalog_from_label(&conn.label()), conn.catalog())
            },
            |text, mode, out| {
                connection
                    .borrow_mut()
                    .execute(text, mode, out, &mut interrupt)
            },
        )
    }
}
