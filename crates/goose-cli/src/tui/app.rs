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

//! Core state machine, backend event handling, and lifecycle for the interactive workbench.

pub(crate) mod commands;
pub(crate) mod input;
pub(crate) mod render;

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use goose_dataframe::ExecutionProgressSnapshot;
use ratatui::layout::Rect;

use crate::cli::OutputFormat;
use crate::output::GridCellKind;
use crate::output::QueryOutput;
use crate::repl::CatalogSnapshot;
use crate::repl::ReplSettings;
use crate::repl::Session;
use crate::repl::history;
use crate::repl::history::ReplHistory;
use crate::tui::TuiStartupMode;
#[cfg(feature = "test-utils")]
use crate::tui::catalog::CatalogAction;
use crate::tui::catalog::CatalogExplorer;
use crate::tui::editor::SqlEditor;
use crate::tui::explore::ExplorePipeline;
use crate::tui::grid::ResultGrid;
use crate::tui::inline_table::InlineTable;
use crate::tui::plan::PlanView;
use crate::tui::telemetry::LiveTelemetry;
use crate::tui::telemetry::ProfileView;
use crate::tui::theme::Theme;
use crate::tui::theme::ThemeKind;
use crate::tui::transcript::Transcript;
use crate::tui::transcript::TurnBody;

pub(crate) const EXPORT_FORMATS: [OutputFormat; 5] = [
    OutputFormat::Csv,
    OutputFormat::Tsv,
    OutputFormat::Jsonl,
    OutputFormat::Json,
    OutputFormat::Markdown,
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FocusPane {
    Catalog,
    Prompt,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InspectorTab {
    Results,
    Plan,
    Profile,
}

impl InspectorTab {
    pub(crate) fn next(self) -> Self {
        match self {
            Self::Results => Self::Plan,
            Self::Plan => Self::Profile,
            Self::Profile => Self::Results,
        }
    }

    pub(crate) fn prev(self) -> Self {
        match self {
            Self::Results => Self::Profile,
            Self::Plan => Self::Results,
            Self::Profile => Self::Plan,
        }
    }
}

#[derive(Clone, Debug)]
pub enum BackendRequest {
    Execute {
        sql: String,
        explain: bool,
        table_pattern: Option<String>,
        plan_only: bool,
        allow_meta: bool,
    },
    Connect {
        args: String,
    },
    RefreshCatalog,
    GenerateSql {
        prompt: String,
        catalog: String,
        snapshot: CatalogSnapshot,
    },
}

pub enum BackendEvent {
    SqlError(exn::Exn<crate::error::CliError>),
    Progress {
        snapshot: ExecutionProgressSnapshot,
        requested_workers: u64,
    },
    /// Completed output of an earlier statement in a multi-statement submission;
    /// subsequent statements in the same submission are still running.
    StatementOutput {
        sql: String,
        output: Arc<QueryOutput>,
        table_pattern: Option<String>,
        plan_only: bool,
        expanded: bool,
    },
    /// Completed status message of an earlier statement in a multi-statement submission.
    StatementMessage {
        text: String,
    },
    QueryFinished {
        sql: String,
        output: Arc<QueryOutput>,
        table_pattern: Option<String>,
        plan_only: bool,
        catalog: Option<CatalogSnapshot>,
        connection_label: String,
        catalogs: Vec<String>,
    },
    Message {
        text: String,
        catalog: Option<CatalogSnapshot>,
        connection_label: String,
        catalogs: Vec<String>,
    },
    Error {
        message: String,
        interrupted: bool,
    },
    CatalogRefreshed {
        snapshot: CatalogSnapshot,
        connection_label: String,
        catalogs: Vec<String>,
    },
    SqlGenerated {
        sql: String,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StatusKind {
    Ready,
    Running,
    Error,
    Cancelled,
}

#[derive(Clone, Debug)]
pub enum Modal {
    Help,
    Inspector {
        tab: InspectorTab,
    },
    CellInspector {
        scroll: u16,
    },
    HistorySearch {
        query: String,
        selected: usize,
    },
    Export {
        path: String,
        format_idx: usize,
        error: Option<String>,
    },
    ColumnFilter {
        column: String,
        kind: GridCellKind,
        op_idx: usize,
        value: String,
        error: Option<String>,
    },
}

#[derive(Clone, Copy, Default)]
pub(crate) struct LayoutHitbox {
    pub(crate) catalog: Rect,
    pub(crate) transcript: Rect,
    pub(crate) composer: Rect,
    pub(crate) inspector_tabs: Rect,
    pub(crate) inspector_body: Rect,
}

pub(crate) enum ScriptQueueItem {
    Meta {
        text: String,
        plan_only: bool,
    },
    Sql {
        sql: String,
        expanded: bool,
        plan_only: bool,
    },
    PopDepth,
}

impl ScriptQueueItem {
    pub(crate) fn is_meta(&self) -> bool {
        matches!(self, Self::Meta { .. })
    }
}

pub struct WorkbenchApp {
    pub connection_label: String,
    pub catalogs: Vec<String>,
    pub(crate) catalog_snapshot: CatalogSnapshot,
    pub catalog: CatalogExplorer,
    pub transcript: Transcript,
    pub editor: SqlEditor,
    pub grid: ResultGrid,
    pub plan: PlanView,
    pub profile: ProfileView,
    pub live: LiveTelemetry,
    pub focus: FocusPane,
    pub modal: Option<Modal>,
    pub status: StatusKind,
    pub(crate) status_detail: String,
    pub session: Session,
    pub history: ReplHistory,
    pub theme_kind: ThemeKind,
    pub(crate) detected_theme: ThemeKind,
    pub last_sql: String,
    pub(crate) last_output: Option<Arc<QueryOutput>>,
    /// A `.connect` is running. Once it succeeds, connection-bound result state is cleared.
    pub(crate) pending_connect: bool,
    /// A context switch (`.connect`, `.use`, or `USE ...`) is running; if it fails, queued
    /// follow-up statements must abort instead of executing against the previous target.
    pub(crate) pending_context_switch: bool,
    pub explore: ExplorePipeline,
    pub(crate) explore_rollback: Option<ExplorePipeline>,
    pub(crate) pending_explore_dispatch: bool,
    pub(crate) auto_open_inspector: bool,
    pub(crate) cwd: Option<PathBuf>,
    pub should_quit: bool,
    pub(crate) pending_requests: Vec<BackendRequest>,
    /// Whether a background catalog refresh is currently queued or running on the driver.
    pub(crate) pending_refresh: bool,
    pub(crate) script_queue: std::collections::VecDeque<ScriptQueueItem>,
    /// Per-nesting-depth failure flag for active `.read` scripts; `script_failed.len()` is the
    /// active `.read` depth, so a parent SQL error does not poison an inner child script's exit.
    pub(crate) script_failed: Vec<bool>,
    pub(crate) pending_force_expanded: bool,
    pub(crate) pending_meta_suffix: Option<String>,
    pub(crate) cancel_requested: bool,
    pub(crate) run_started_ns: Option<u64>,
    pub(crate) last_interrupt_empty: bool,
    pub(crate) hitbox: LayoutHitbox,
}

struct QueryOutputRecord {
    sql: String,
    output: Arc<QueryOutput>,
    table_pattern: Option<String>,
    plan_only: bool,
    expanded: bool,
    is_final: bool,
}

impl WorkbenchApp {
    pub(crate) fn ctx(&self) -> &Arc<goose_ir::GlobalContext> {
        self.session.settings.ctx()
    }

    #[cfg(feature = "test-utils")]
    pub fn new(
        connection_label: String,
        connection_origin: String,
        catalogs: Vec<String>,
        snapshot: CatalogSnapshot,
        settings: ReplSettings,
        cwd: Option<&std::path::Path>,
    ) -> Self {
        let color = settings.editor.color && crate::repl::color_enabled(settings.ctx());
        let theme_kind = if color {
            ThemeKind::StudioDark
        } else {
            ThemeKind::Mono
        };
        Self::with_theme(
            connection_label,
            connection_origin,
            catalogs,
            snapshot,
            settings,
            cwd,
            theme_kind,
        )
    }

    pub fn with_theme(
        connection_label: String,
        connection_origin: String,
        catalogs: Vec<String>,
        snapshot: CatalogSnapshot,
        settings: ReplSettings,
        cwd: Option<&std::path::Path>,
        theme_kind: ThemeKind,
    ) -> Self {
        let history_path = settings.editor.history_file.clone();
        let history_size = settings.editor.history_size;
        let color = settings.editor.color && crate::repl::color_enabled(settings.ctx());
        let theme_kind = if color { theme_kind } else { ThemeKind::Mono };
        let mut history = ReplHistory::with_limit(history_size);
        let mut transcript = Transcript::new(
            connection_label.clone(),
            connection_origin,
            catalogs.clone(),
        );
        let mut session = Session::new(settings, history_path);
        if let Some(path) = session.history_path.clone()
            && let Err(error) = history::load(&mut history, &path)
        {
            transcript.push_notice(format!("warning: {}", history::error("load", error)));
            session.history_path = None;
        }
        let mut catalog = CatalogExplorer::new();
        catalog.update(snapshot.clone(), cwd);
        Self {
            connection_label,
            catalogs,
            catalog_snapshot: snapshot,
            catalog,
            transcript,
            editor: SqlEditor::new(),
            grid: ResultGrid::empty(),
            plan: PlanView::default(),
            profile: ProfileView::default(),
            live: LiveTelemetry::default(),
            focus: FocusPane::Prompt,
            modal: None,
            status: StatusKind::Ready,
            status_detail: "Ready".to_owned(),
            session,
            history,
            theme_kind,
            detected_theme: theme_kind,
            last_sql: String::new(),
            last_output: None,
            pending_connect: false,
            pending_context_switch: false,
            explore: ExplorePipeline::default(),
            explore_rollback: None,
            pending_explore_dispatch: false,
            auto_open_inspector: false,
            cwd: cwd.map(std::path::Path::to_path_buf),
            should_quit: false,
            pending_requests: Vec::new(),
            pending_refresh: false,
            script_queue: std::collections::VecDeque::new(),
            script_failed: Vec::new(),
            pending_force_expanded: false,
            pending_meta_suffix: None,
            cancel_requested: false,
            run_started_ns: None,
            last_interrupt_empty: false,
            hitbox: LayoutHitbox::default(),
        }
    }

    pub(crate) fn apply_startup_mode(&mut self, mode: TuiStartupMode, now_ns: u64) {
        #[cfg(not(feature = "test-utils"))]
        let _ = now_ns;
        match mode {
            TuiStartupMode::Prompt => {}
            #[cfg(feature = "test-utils")]
            TuiStartupMode::ExploreFile { path, preview_sql } => {
                self.auto_open_inspector = true;
                let file_name = path.file_name().and_then(|s| s.to_str()).unwrap_or("file");
                self.dispatch_sql(&preview_sql, None, false, now_ns);
                self.status_detail = format!("Loading {file_name}…");
            }
            #[cfg(feature = "test-utils")]
            TuiStartupMode::ExploreDir => {
                let Some(dir) = self.cwd.clone() else {
                    return;
                };
                let scan = crate::local_scan::scan_local_data_files(&dir);
                self.catalog.set_local_files_from_scan(&dir, &scan);
                if scan.files.is_empty() {
                    return;
                }
                self.catalog.visible = true;
                self.focus = FocusPane::Catalog;
                self.focus_first_local_file();
                self.status_detail = format!(
                    "{} local data {} · Enter to preview",
                    scan.files.len(),
                    if scan.files.len() == 1 {
                        "file"
                    } else {
                        "files"
                    }
                );
            }
        }
    }

    #[cfg(feature = "test-utils")]
    fn focus_first_local_file(&mut self) {
        self.catalog.selected = 0;
        self.catalog.scroll = 0;
        loop {
            if matches!(
                self.catalog.insert_selected(),
                Some(CatalogAction::InsertText(text)) if text.starts_with('\'')
            ) {
                return;
            }
            let before = self.catalog.selected;
            self.catalog.move_down();
            if self.catalog.selected == before {
                self.catalog.selected = 0;
                return;
            }
        }
    }

    pub(crate) fn theme(&self) -> Theme {
        let effective =
            if self.session.settings.editor.color && crate::repl::color_enabled(self.ctx()) {
                self.theme_kind
            } else {
                ThemeKind::Mono
            };
        Theme::from_kind(effective)
    }

    /// Theme used for inline (non-alternate-screen) rendering: preserves the terminal's own
    /// background when the active theme matches the auto-detected polarity.
    pub fn inline_theme(&self) -> Theme {
        let theme = self.theme();
        if self.theme_kind == self.detected_theme {
            theme.with_transparent_bg()
        } else {
            theme
        }
    }

    pub fn is_running(&self) -> bool {
        self.status == StatusKind::Running
    }

    pub fn drain_requests(&mut self) -> Vec<BackendRequest> {
        std::mem::take(&mut self.pending_requests)
    }

    pub fn take_cancel_request(&mut self) -> bool {
        std::mem::take(&mut self.cancel_requested)
    }

    pub(crate) fn save_history(&mut self) {
        if let Some(path) = &self.session.history_path {
            let _ = history::save(&mut self.history, path);
        }
    }

    pub(crate) fn tick(&mut self, now_ns: u64) {
        if let Some(started) = self.run_started_ns
            && self.live.active
        {
            self.live.elapsed = Duration::from_nanos(now_ns.saturating_sub(started));
        }
    }

    pub fn exit_result(self) -> exn::Result<(), crate::error::CliError> {
        Ok(())
    }

    pub(crate) fn script_depth(&self) -> usize {
        self.script_failed.len()
    }

    pub(crate) fn clear_script_state(&mut self) {
        self.script_queue.clear();
        self.script_failed.clear();
    }

    pub(crate) fn has_inflight_request(&self) -> bool {
        self.is_running() || self.pending_refresh || !self.pending_requests.is_empty()
    }

    fn record_query_output(&mut self, record: QueryOutputRecord, now_ns: u64) {
        let QueryOutputRecord {
            sql,
            output,
            table_pattern,
            plan_only,
            expanded,
            is_final,
        } = record;
        let force_expanded = if is_final {
            std::mem::take(&mut self.pending_force_expanded) || expanded
        } else {
            expanded
        };
        let mut render_opts = self.session.settings.render.clone();
        if output.profile.is_none() {
            render_opts.profile_export = None;
        } else if self.session.settings.render.profile_export.take().is_some() {
            // Armed `.perf export <file>` in TUI is one-shot (like `.once`): disarm it on
            // the live session immediately so future queries do not silently overwrite
            // `<file>`.
            self.session.settings.render.no_sql = false;
        }
        render_opts.table_pattern = table_pattern;
        if force_expanded {
            render_opts.expanded = crate::config::ExpandedMode::On;
        }
        let exported_profile =
            match render_opts.export_artifacts(&output, &sql, self.session.settings.profile) {
                Ok(exported) => exported,
                Err(err) => {
                    self.transcript
                        .push_notice(format!("artifact export failed: {err}"));
                    None
                }
            };
        if let Some(ref explain_txt) = output.explain_text {
            self.plan.set_text(explain_txt);
        } else if !output.plans.is_empty() {
            self.plan.set_text(&output.plans);
        }
        self.profile.load(&output);
        self.last_output = Some(output.clone());
        self.last_sql = sql.clone();
        let was_explore = if is_final {
            self.explore_rollback = None;
            std::mem::take(&mut self.pending_explore_dispatch)
        } else {
            false
        };
        let prev_col = was_explore
            .then(|| self.grid.selected_column_name().map(str::to_owned))
            .flatten();
        if !was_explore {
            self.explore = ExplorePipeline::new(&sql);
        }

        let is_explain_stmt = plan_only || output.explain_text.is_some();
        match self.session.write_output_if_redirected(
            &output,
            &render_opts,
            self.session.settings.explain,
            self.session.settings.profile,
        ) {
            Ok(Some(path)) => {
                let rows = output.total_rows;
                let wall_ms = output.wall_ms;
                self.grid = ResultGrid::from_output(output, &render_opts);
                if let Some(col_name) = &prev_col {
                    self.grid.select_column_by_name(col_name);
                }
                let timing = if self.session.settings.timer {
                    format!(" · {wall_ms:.2} ms")
                } else {
                    String::new()
                };
                let msg = format!(
                    "Wrote {rows} rows ({}) to {}{timing}",
                    render_opts.format.name(),
                    path.display()
                );
                if is_final {
                    self.auto_open_inspector = false;
                    self.status = StatusKind::Ready;
                    self.status_detail = msg.clone();
                    self.transcript.finish_running(TurnBody::Message(msg));
                    if let Some(exported) = &exported_profile {
                        let notice = format!("Exported profile report: {}", exported.display());
                        self.transcript.push_notice(notice.clone());
                        self.status_detail = format!("{notice} · {}", self.status_detail);
                    }
                    self.pump_script_queue(now_ns);
                } else {
                    self.transcript.push_intermediate(TurnBody::Message(msg));
                    if let Some(exported) = &exported_profile {
                        self.transcript.push_intermediate(TurnBody::Message(format!(
                            "Exported profile report: {}",
                            exported.display()
                        )));
                    }
                }
            }
            Err(err) => {
                let body = TurnBody::Error(err.to_string());
                if is_final {
                    self.auto_open_inspector = false;
                    self.status = StatusKind::Error;
                    self.status_detail = "Error".to_owned();
                    self.transcript.finish_running(body);
                    self.clear_script_state();
                } else {
                    self.transcript.push_intermediate(body);
                }
            }
            Ok(None) if is_explain_stmt => {
                let plan_text = output
                    .explain_text
                    .clone()
                    .unwrap_or_else(|| output.plans.clone());
                let body = TurnBody::Plan {
                    wall_ms: output.wall_ms,
                    text: plan_text,
                };
                if is_final {
                    self.auto_open_inspector = false;
                    self.status = StatusKind::Ready;
                    self.status_detail = format!("Plan · {:.2} ms", output.wall_ms);
                    self.transcript.finish_running(body);
                    if let Some(exported) = &exported_profile {
                        let notice = format!("Exported profile report: {}", exported.display());
                        self.transcript.push_notice(notice.clone());
                        self.status_detail = format!("{notice} · {}", self.status_detail);
                    }
                    self.pump_script_queue(now_ns);
                } else {
                    self.transcript.push_intermediate(body);
                    if let Some(exported) = &exported_profile {
                        self.transcript.push_intermediate(TurnBody::Message(format!(
                            "Exported profile report: {}",
                            exported.display()
                        )));
                    }
                }
            }
            Ok(None) => {
                let rows = output.total_rows;
                let wall_ms = output.wall_ms;
                let inline = InlineTable::from_output(
                    &output,
                    &render_opts,
                    self.session.settings.explain,
                    self.session.settings.profile,
                    self.session.settings.timer,
                );
                self.grid = ResultGrid::from_output(output, &render_opts);
                if let Some(col_name) = &prev_col {
                    self.grid.select_column_by_name(col_name);
                }
                let body = TurnBody::Table(Box::new(inline));
                if is_final {
                    if std::mem::take(&mut self.auto_open_inspector)
                        && self.modal.is_none()
                        && self.grid.has_data()
                    {
                        self.modal = Some(Modal::Inspector {
                            tab: InspectorTab::Results,
                        });
                    }
                    self.status = StatusKind::Ready;
                    self.status_detail = format!("{rows} rows · {wall_ms:.2} ms");
                    self.transcript.finish_running(body);
                    if let Some(exported) = &exported_profile {
                        let notice = format!("Exported profile report: {}", exported.display());
                        self.transcript.push_notice(notice.clone());
                        self.status_detail = format!("{notice} · {}", self.status_detail);
                    }
                    self.pump_script_queue(now_ns);
                } else {
                    self.transcript.push_intermediate(body);
                    if let Some(exported) = &exported_profile {
                        self.transcript.push_intermediate(TurnBody::Message(format!(
                            "Exported profile report: {}",
                            exported.display()
                        )));
                    }
                }
            }
        }
    }

    pub fn handle_backend_event(&mut self, event: BackendEvent, now_ns: u64) {
        match event {
            BackendEvent::Progress {
                snapshot,
                requested_workers,
            } => {
                if self.live.active {
                    let elapsed = self.run_started_ns.map_or(Duration::ZERO, |s| {
                        Duration::from_nanos(now_ns.saturating_sub(s))
                    });
                    self.live.observe(elapsed, snapshot, requested_workers);
                }
            }
            BackendEvent::StatementOutput {
                sql,
                output,
                table_pattern,
                plan_only,
                expanded,
            } => {
                self.record_query_output(
                    QueryOutputRecord {
                        sql,
                        output,
                        table_pattern,
                        plan_only,
                        expanded,
                        is_final: false,
                    },
                    now_ns,
                );
            }
            BackendEvent::StatementMessage { text } => {
                let trimmed = text.trim();
                if !trimmed.is_empty() {
                    self.transcript
                        .push_intermediate(TurnBody::Message(trimmed.to_owned()));
                }
            }
            BackendEvent::QueryFinished {
                sql,
                output,
                table_pattern,
                plan_only,
                catalog,
                connection_label,
                catalogs,
            } => {
                self.live.stop();
                self.run_started_ns = None;
                self.pending_meta_suffix = None;
                self.pending_connect = false;
                self.pending_context_switch = false;
                self.sync_catalog(connection_label, catalogs, catalog);
                self.record_query_output(
                    QueryOutputRecord {
                        sql,
                        output,
                        table_pattern,
                        plan_only,
                        expanded: false,
                        is_final: true,
                    },
                    now_ns,
                );
            }
            BackendEvent::Message {
                text,
                catalog,
                connection_label,
                catalogs,
            } => {
                self.live.stop();
                self.run_started_ns = None;
                self.pending_force_expanded = false;
                self.pending_context_switch = false;
                self.pending_explore_dispatch = false;
                self.explore_rollback = None;
                self.auto_open_inspector = false;
                self.session.once = None;
                if std::mem::take(&mut self.pending_connect) {
                    self.last_output = None;
                    self.last_sql.clear();
                    self.grid = ResultGrid::empty();
                    self.plan = PlanView::default();
                    self.profile = ProfileView::default();
                    self.explore = ExplorePipeline::default();
                    self.explore_rollback = None;
                    if matches!(
                        self.modal,
                        Some(
                            Modal::Inspector { .. }
                                | Modal::CellInspector { .. }
                                | Modal::Export { .. }
                                | Modal::ColumnFilter { .. }
                        )
                    ) {
                        self.modal = None;
                    }
                }
                let suffix = self.pending_meta_suffix.take();
                self.sync_catalog(connection_label, catalogs, catalog);
                self.status = StatusKind::Ready;
                self.status_detail = "OK".to_owned();
                let trimmed = text.trim();
                let body = match (trimmed.is_empty(), suffix.as_deref().map(str::trim_end)) {
                    (false, Some(extra)) if !extra.is_empty() => format!("{trimmed}\n{extra}"),
                    (true, Some(extra)) if !extra.is_empty() => extra.to_owned(),
                    (false, _) => trimmed.to_owned(),
                    (true, _) => "OK".to_owned(),
                };
                self.transcript.finish_running(TurnBody::Message(body));
                self.pump_script_queue(now_ns);
            }
            BackendEvent::SqlError(error) => {
                let interrupted = error.is_interrupted();
                let message = error.to_string();
                self.handle_backend_event(
                    BackendEvent::Error {
                        message,
                        interrupted,
                    },
                    now_ns,
                );
            }
            BackendEvent::Error {
                message,
                interrupted,
            } => {
                self.live.stop();
                self.run_started_ns = None;
                self.pending_force_expanded = false;
                self.pending_meta_suffix = None;
                let was_connect = std::mem::take(&mut self.pending_connect);
                let was_context_switch = std::mem::take(&mut self.pending_context_switch);
                self.pending_explore_dispatch = false;
                self.pending_refresh = false;
                self.auto_open_inspector = false;
                if let Some(prev) = self.explore_rollback.take() {
                    self.explore = prev;
                }
                self.session.once = None;
                if interrupted {
                    self.clear_script_state();
                    self.status = StatusKind::Cancelled;
                    self.status_detail = "Cancelled".to_owned();
                    self.transcript.finish_running(TurnBody::Cancelled);
                } else {
                    self.status = StatusKind::Error;
                    self.status_detail = "Error".to_owned();
                    self.transcript.finish_running(TurnBody::Error(message));
                    if self.script_failed.is_empty() || was_connect || was_context_switch {
                        self.clear_script_state();
                    } else {
                        if let Some(failed) = self.script_failed.last_mut() {
                            *failed = true;
                        }
                        self.pump_script_queue(now_ns);
                    }
                }
            }
            BackendEvent::CatalogRefreshed {
                snapshot,
                connection_label,
                catalogs,
            } => {
                self.pending_refresh = false;
                self.catalog.refresh_local_files();
                self.sync_catalog(connection_label, catalogs, Some(snapshot));
                self.status_detail = "Catalog refreshed".to_owned();
            }
            BackendEvent::SqlGenerated { sql } => {
                self.live.stop();
                self.run_started_ns = None;
                self.pending_force_expanded = false;
                self.pending_meta_suffix = None;
                self.status = StatusKind::Ready;
                self.status_detail = "SQL ready in editor (Enter to run)".to_owned();
                self.transcript.finish_running(TurnBody::Message(
                    "Generated SQL loaded into prompt (review & press Enter to run).".to_owned(),
                ));
                self.editor.set_text(&sql);
                self.focus = FocusPane::Prompt;
            }
        }
    }

    fn sync_catalog(
        &mut self,
        connection_label: String,
        catalogs: Vec<String>,
        snapshot: Option<CatalogSnapshot>,
    ) {
        self.connection_label = connection_label.clone();
        self.catalogs = catalogs.clone();
        self.transcript.update_banner(connection_label, catalogs);
        if let Some(snap) = snapshot {
            self.catalog_snapshot = snap.clone();
            let cwd = self.cwd.clone().or_else(|| std::env::current_dir().ok());
            self.catalog.update(snap, cwd.as_deref());
        }
    }

    pub(crate) fn filtered_history(&self, query: &str) -> Vec<String> {
        let needle = query.trim().to_ascii_lowercase();
        self.history
            .iter()
            .rev()
            .filter(|entry| needle.is_empty() || entry.to_ascii_lowercase().contains(&needle))
            .cloned()
            .collect()
    }

    #[cfg(feature = "test-utils")]
    pub fn apply_startup_explore_file(&mut self, path: PathBuf, preview_sql: String, now_ns: u64) {
        self.apply_startup_mode(TuiStartupMode::ExploreFile { path, preview_sql }, now_ns);
    }

    #[cfg(feature = "test-utils")]
    pub fn apply_startup_explore_dir(&mut self, now_ns: u64) {
        self.apply_startup_mode(TuiStartupMode::ExploreDir, now_ns);
    }

    #[cfg(feature = "test-utils")]
    pub fn scan_local_data_files_for_test(root: &std::path::Path) -> (Vec<(String, String)>, bool) {
        let scan = crate::local_scan::scan_local_data_files(root);
        let files = scan
            .files
            .into_iter()
            .map(|entry| (entry.rel_path, entry.kind))
            .collect();
        (files, scan.truncated)
    }

    #[cfg(feature = "test-utils")]
    pub const MAX_LOCAL_SCAN_ENTRIES_FOR_TEST: usize = crate::local_scan::MAX_LOCAL_SCAN_ENTRIES;

    #[cfg(feature = "test-utils")]
    pub fn inspector_body_rect(&self) -> Rect {
        self.hitbox.inspector_body
    }

    #[cfg(feature = "test-utils")]
    pub fn handle_mouse_event(&mut self, mouse: crossterm::event::MouseEvent, now_ns: u64) {
        self.handle_mouse(mouse, now_ns);
    }

    #[cfg(feature = "test-utils")]
    pub fn ai_build_schema_json(prompt: &str, catalog: &str, snapshot: &CatalogSnapshot) -> String {
        crate::tui::ai::build_schema_json(prompt, catalog, snapshot)
    }

    #[cfg(feature = "test-utils")]
    pub fn ai_extract_sql(raw: &str) -> exn::Result<String, crate::error::CliError> {
        crate::tui::ai::extract_generated_sql(raw)
    }

    #[cfg(feature = "test-utils")]
    pub fn ai_run_command(
        ai_cmd: &str,
        prompt: &str,
        catalog: &str,
        snapshot: &CatalogSnapshot,
        cancel: &std::sync::atomic::AtomicBool,
    ) -> exn::Result<String, crate::error::CliError> {
        let active = crate::tui::ai::ActiveAiChild::default();
        crate::tui::ai::run_ai_command(ai_cmd, prompt, catalog, snapshot, cancel, &active)
    }
}
