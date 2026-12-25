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

//! Core state machine, inline REPL layout, overlays, and input handling.

use std::sync::Arc;
use std::time::Duration;

use crossterm::event::KeyCode;
use crossterm::event::KeyEvent;
use crossterm::event::KeyModifiers;
use crossterm::event::MouseButton;
use crossterm::event::MouseEvent;
use crossterm::event::MouseEventKind;
use goose_dataframe::ExecutionProgressSnapshot;
use ratatui::Frame;
use ratatui::layout::Constraint;
use ratatui::layout::Direction;
use ratatui::layout::Layout;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::Line;
use ratatui::text::Span;
use ratatui::widgets::Block;
use ratatui::widgets::Paragraph;
use unicode_width::UnicodeWidthStr as _;

use crate::cli::OutputFormat;
use crate::output::QueryOutput;
use crate::repl::Destination;
use crate::repl::ReplSettings;
use crate::repl::Session;
use crate::repl::helper::CatalogSnapshot;
use crate::repl::helper::is_complete;
use crate::repl::history;
use crate::repl::history::ReplHistory;
use crate::repl::registry;
use crate::repl::registry::CommandId;
use crate::tui::catalog::CatalogAction;
use crate::tui::catalog::CatalogExplorer;
use crate::tui::catalog::truncate_ellipsis;
use crate::tui::editor::ComposerRenderCtx;
use crate::tui::editor::SqlEditor;
use crate::tui::editor::format_prompt;
use crate::tui::grid::ResultGrid;
use crate::tui::modals;
use crate::tui::modals::replace_extension;
use crate::tui::plan::PlanView;
use crate::tui::telemetry::LiveTelemetry;
use crate::tui::telemetry::ProfileView;
use crate::tui::theme::Theme;
use crate::tui::theme::ThemeKind;
use crate::tui::transcript::InlineTable;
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
    fn next(self) -> Self {
        match self {
            Self::Results => Self::Plan,
            Self::Plan => Self::Profile,
            Self::Profile => Self::Results,
        }
    }

    fn prev(self) -> Self {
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
    },
    Connect {
        args: String,
    },
    RefreshCatalog,
}

pub enum BackendEvent {
    SqlError(exn::Exn<crate::error::CliError>),
    Progress {
        snapshot: ExecutionProgressSnapshot,
        requested_workers: u64,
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
}

#[derive(Clone, Copy, Default)]
pub(crate) struct LayoutHitbox {
    pub(crate) catalog: Rect,
    pub(crate) transcript: Rect,
    pub(crate) composer: Rect,
    pub(crate) inspector_tabs: Rect,
    pub(crate) inspector_body: Rect,
}

enum ScriptQueueItem {
    Entry(String),
    PopDepth,
}

pub struct WorkbenchApp {
    pub connection_label: String,
    pub catalogs: Vec<String>,
    pub catalog_snapshot: CatalogSnapshot,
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
    pub status_detail: String,
    pub session: Session,
    pub history: ReplHistory,
    pub theme_kind: ThemeKind,
    detected_theme: ThemeKind,
    pub(crate) last_sql: String,
    pub should_quit: bool,
    first_error: Option<exn::Exn<crate::error::CliError>>,
    pending_requests: Vec<BackendRequest>,
    script_queue: std::collections::VecDeque<ScriptQueueItem>,
    script_depth: usize,
    pending_force_expanded: bool,
    cancel_requested: bool,
    run_started_ns: Option<u64>,
    last_interrupt_empty: bool,
    pub(crate) hitbox: LayoutHitbox,
}

impl WorkbenchApp {
    #[cfg(feature = "test-utils")]
    pub fn new(
        connection_label: String,
        connection_origin: String,
        catalogs: Vec<String>,
        snapshot: CatalogSnapshot,
        settings: ReplSettings,
        cwd: Option<&std::path::Path>,
    ) -> Self {
        let color = settings.editor.color && crate::repl::color_enabled();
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
        let color = settings.editor.color && crate::repl::color_enabled();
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
            should_quit: false,
            first_error: None,
            pending_requests: Vec::new(),
            script_queue: std::collections::VecDeque::new(),
            script_depth: 0,
            pending_force_expanded: false,
            cancel_requested: false,
            run_started_ns: None,
            last_interrupt_empty: false,
            hitbox: LayoutHitbox::default(),
        }
    }

    pub fn theme(&self) -> Theme {
        let effective = if self.session.settings.editor.color && crate::repl::color_enabled() {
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

    /// Computes the exact number of rows needed for the bottom inline viewport (active inline
    /// panel/modal, optional live progress, optional completion drawer, composer, and status bar).
    pub fn inline_viewport_height(&self, max_height: u16) -> u16 {
        if let Some(modal) = &self.modal {
            let h = match modal {
                Modal::Inspector { .. } | Modal::CellInspector { .. } => {
                    ((max_height * 3) / 5).clamp(12, 22)
                }
                Modal::Help => 22,
                Modal::HistorySearch { .. } => 14,
                Modal::Export { .. } => 10,
            };
            return h.min(max_height).max(4);
        }
        if self.catalog.visible {
            return 16u16.min(max_height).max(6);
        }
        let running_h: u16 = if self.is_running() { 2 } else { 0 };
        let popup_h: u16 = self
            .editor
            .completion
            .as_ref()
            .filter(|p| !p.items.is_empty())
            .map_or(0, |p| (p.items.len().min(8) + 2) as u16);
        let composer_h = self.editor.desired_height();
        let total = running_h
            .saturating_add(popup_h)
            .saturating_add(composer_h)
            .saturating_add(3);
        total.clamp(4, max_height.max(4))
    }

    /// Drains newly committed banner/prompt/result lines for `Terminal::insert_before`.
    pub fn take_pending_scrollback(&mut self, width: u16) -> Vec<Line<'static>> {
        let theme = self.inline_theme();
        self.transcript.take_pending_scrollback_lines(
            usize::from(width),
            self.session.settings.render.show_types,
            theme,
        )
    }

    /// Renders the bottom inline viewport (active overlay panel, catalog drawer, or live
    /// progress + completion menu + composer + status bar) while keeping native scrollback intact.
    pub fn render_inline(&mut self, frame: &mut Frame<'_>) {
        let area = frame.area();
        if area.width == 0 || area.height == 0 {
            return;
        }
        if let Some(modal) = self.modal.clone() {
            let theme = self.theme();
            modals::render_modal_in(self, frame, area, &modal, theme);
            return;
        }
        let theme = self.inline_theme();
        frame.render_widget(Block::default().style(theme.base()), area);

        if self.catalog.visible && area.height >= 7 {
            let composer_h = self
                .editor
                .desired_height()
                .min(area.height.saturating_sub(6).max(1));
            let rows = Layout::default()
                .direction(Direction::Vertical)
                .constraints([
                    Constraint::Min(3),
                    Constraint::Length(1),
                    Constraint::Length(composer_h),
                    Constraint::Length(1),
                    Constraint::Length(1),
                ])
                .split(area);
            self.hitbox.catalog = rows[0];
            self.hitbox.transcript = Rect::default();
            self.hitbox.composer = rows[2];
            self.catalog.render(
                frame,
                rows[0],
                self.theme(),
                self.focus == FocusPane::Catalog,
            );
            if let Some((cx, cy)) = self.render_composer_chrome(
                frame,
                [rows[1], rows[2], rows[3], rows[4]],
                self.focus == FocusPane::Prompt,
                theme,
            ) {
                frame.set_cursor_position((cx, cy));
            }
            return;
        }

        let running_h: u16 = if self.is_running() { 2 } else { 0 };
        let popup_h: u16 = self
            .editor
            .completion
            .as_ref()
            .filter(|p| !p.items.is_empty())
            .map_or(0, |p| (p.items.len().min(8) + 2) as u16);
        let fixed_chrome = running_h.saturating_add(3);
        let avail_for_popup_and_composer = area.height.saturating_sub(fixed_chrome);
        let composer_h = self
            .editor
            .desired_height()
            .min(avail_for_popup_and_composer.max(1));
        let eff_popup_h = popup_h.min(avail_for_popup_and_composer.saturating_sub(composer_h));

        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Length(running_h),
                Constraint::Length(eff_popup_h),
                Constraint::Length(1),
                Constraint::Length(composer_h),
                Constraint::Length(1),
                Constraint::Length(1),
            ])
            .split(area);

        let running_area = rows[0];
        self.hitbox.catalog = Rect::default();
        self.hitbox.transcript = Rect::default();
        self.hitbox.composer = rows[3];

        if running_h > 0 && running_area.height > 0 {
            let lines = self.transcript.running_progress_lines(
                &self.live,
                usize::from(running_area.width),
                theme,
            );
            frame.render_widget(
                Paragraph::new(lines).style(Style::default().bg(theme.bg)),
                running_area,
            );
        }

        if let Some((cx, cy)) =
            self.render_composer_chrome(frame, [rows[2], rows[3], rows[4], rows[5]], true, theme)
        {
            frame.set_cursor_position((cx, cy));
        }
    }

    fn render_composer_chrome(
        &mut self,
        frame: &mut Frame<'_>,
        [top_rule_area, composer_area, bot_rule_area, status_area]: [Rect; 4],
        focused: bool,
        theme: Theme,
    ) -> Option<(u16, u16)> {
        let top_highlight = if self.is_running() {
            Some(theme.brand_orange)
        } else if focused {
            Some(theme.border_focus)
        } else {
            None
        };
        let hairline = "─".repeat(usize::from(top_rule_area.width));
        frame.render_widget(
            Paragraph::new(Span::styled(
                hairline.clone(),
                theme.rule_style(top_highlight),
            ))
            .style(Style::default().bg(theme.bg)),
            top_rule_area,
        );

        let ghost = self
            .editor
            .ghost_hint(&self.history, self.session.settings.editor.hints);
        let prompt = format_prompt(&self.connection_label);
        let cursor = self.editor.render_composer(
            frame,
            composer_area,
            theme,
            ComposerRenderCtx {
                prompt: &prompt,
                focused,
                running: self.is_running(),
                ghost_hint: ghost.as_deref(),
            },
        );

        frame.render_widget(
            Paragraph::new(Span::styled(hairline, theme.rule_style(None)))
                .style(Style::default().bg(theme.bg)),
            bot_rule_area,
        );

        self.render_status_bar(frame, status_area, theme);
        cursor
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

    pub fn save_history(&mut self) {
        if let Some(path) = &self.session.history_path {
            let _ = history::save(&mut self.history, path);
        }
    }

    pub fn tick(&mut self, now_ns: u64) {
        if let Some(started) = self.run_started_ns
            && self.live.active
        {
            self.live.elapsed = Duration::from_nanos(now_ns.saturating_sub(started));
        }
    }

    pub fn exit_result(self) -> exn::Result<(), crate::error::CliError> {
        self.first_error.map_or(Ok(()), Err)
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
                self.sync_catalog(connection_label, catalogs, catalog);
                let force_expanded = std::mem::take(&mut self.pending_force_expanded);
                let mut render_opts = self.session.settings.render.clone();
                render_opts.table_pattern = table_pattern;
                if force_expanded {
                    render_opts.expanded = crate::config::ExpandedMode::On;
                }
                if let Err(err) =
                    render_opts.export_artifacts(&output, &sql, self.session.settings.profile)
                {
                    self.transcript
                        .push_notice(format!("artifact export failed: {err}"));
                }
                if let Some(ref explain_txt) = output.explain_text {
                    self.plan.set_text(explain_txt);
                } else if !output.plans.is_empty() {
                    self.plan.set_text(&output.plans);
                }
                self.profile.load(&output);
                self.last_sql = sql.clone();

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
                        self.status = StatusKind::Ready;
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
                        self.status_detail = msg.clone();
                        self.transcript.finish_running(TurnBody::Message(msg));
                        self.pump_script_queue(now_ns);
                    }
                    Err(err) => {
                        self.status = StatusKind::Error;
                        self.status_detail = "Error".to_owned();
                        self.transcript
                            .finish_running(TurnBody::Error(err.to_string()));
                        self.script_queue.clear();
                        self.script_depth = 0;
                    }
                    Ok(None) if is_explain_stmt => {
                        let plan_text = output
                            .explain_text
                            .clone()
                            .unwrap_or_else(|| output.plans.clone());
                        self.status = StatusKind::Ready;
                        self.status_detail = format!("Plan · {:.2} ms", output.wall_ms);
                        self.transcript.finish_running(TurnBody::Plan {
                            wall_ms: output.wall_ms,
                            text: plan_text,
                        });
                        self.pump_script_queue(now_ns);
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
                        self.status = StatusKind::Ready;
                        self.status_detail = format!("{rows} rows · {wall_ms:.2} ms");
                        self.transcript
                            .finish_running(TurnBody::Table(Box::new(inline)));
                        self.pump_script_queue(now_ns);
                    }
                }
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
                self.session.once = None;
                self.sync_catalog(connection_label, catalogs, catalog);
                self.status = StatusKind::Ready;
                self.status_detail = "OK".to_owned();
                let trimmed = text.trim();
                self.transcript
                    .finish_running(TurnBody::Message(if trimmed.is_empty() {
                        "OK".to_owned()
                    } else {
                        trimmed.to_owned()
                    }));
                self.pump_script_queue(now_ns);
            }
            BackendEvent::SqlError(error) => {
                let interrupted = error.is_interrupted();
                let message = error.to_string();
                if !interrupted && self.first_error.is_none() {
                    let mut reported = (*error).clone();
                    reported.reported = true;
                    self.first_error = Some(error.raise(reported));
                }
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
                self.session.once = None;
                if interrupted {
                    self.script_queue.clear();
                    self.script_depth = 0;
                    self.status = StatusKind::Cancelled;
                    self.status_detail = "Cancelled".to_owned();
                    self.transcript.finish_running(TurnBody::Cancelled);
                } else {
                    self.status = StatusKind::Error;
                    self.status_detail = "Error".to_owned();
                    self.transcript.finish_running(TurnBody::Error(message));
                    self.pump_script_queue(now_ns);
                }
            }
            BackendEvent::CatalogRefreshed {
                snapshot,
                connection_label,
                catalogs,
            } => {
                self.sync_catalog(connection_label, catalogs, Some(snapshot));
                self.status_detail = "Catalog refreshed".to_owned();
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
            let cwd = std::env::current_dir().ok();
            self.catalog.update(snap, cwd.as_deref());
        }
    }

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

        // Ctrl+Q always exits immediately.
        if ctrl && matches!(key.code, KeyCode::Char('q' | 'Q')) {
            if self.is_running() {
                self.cancel_requested = true;
            }
            self.should_quit = true;
            return;
        }

        // Ctrl+C cancels running query, closes modal/completion, clears prompt, or double-exits.
        if ctrl && matches!(key.code, KeyCode::Char('c' | 'C')) {
            if self.is_running() {
                self.cancel_requested = true;
                self.status_detail = "Cancelling…".to_owned();
                self.last_interrupt_empty = false;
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
            self.handle_modal_key(key);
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

    pub fn handle_mouse(&mut self, mouse: MouseEvent) {
        let col = mouse.column;
        let row = mouse.row;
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
                            self.grid.click_at(rel_x, rel_y, show_types);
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
        let color = self.session.settings.editor.color && crate::repl::color_enabled();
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
                KeyCode::Char('e') if !ctrl => {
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
                            KeyCode::Char('g') => self.grid.jump_top(),
                            KeyCode::Char('G') => self.grid.jump_bottom(),
                            KeyCode::Home | KeyCode::Char('0') => self.grid.jump_first_col(),
                            KeyCode::End | KeyCode::Char('$') => self.grid.jump_last_col(),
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
                            KeyCode::Char('g') => self.plan.scroll_y = 0,
                            _ => {}
                        },
                        InspectorTab::Profile => match key.code {
                            KeyCode::Up | KeyCode::Char('k') => self.profile.scroll_up(1),
                            KeyCode::Down | KeyCode::Char('j') => self.profile.scroll_down(1),
                            KeyCode::PageUp => self.profile.scroll_up(15),
                            KeyCode::PageDown => self.profile.scroll_down(15),
                            KeyCode::Char('g') => self.profile.scroll = 0,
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
                        let expanded = registry::expand_path(trimmed);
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

    fn has_inflight_request(&self) -> bool {
        self.is_running() || !self.pending_requests.is_empty()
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
                    if self.editor.accept_completion(&self.catalog_snapshot, true) {
                        return;
                    }
                }
                KeyCode::Left if !ctrl && !alt => {
                    if self.editor.step_back_completion(&self.catalog_snapshot) {
                        return;
                    }
                    self.editor.dismiss_completion();
                }
                KeyCode::Enter => {
                    if self.editor.completion_is_exact_match() && is_complete(&self.editor.text()) {
                        self.editor.dismiss_completion();
                    } else {
                        self.editor.accept_completion(&self.catalog_snapshot, false);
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
                    self.editor.trigger_completion(&self.catalog_snapshot);
                    if let Some(popup) = &self.editor.completion
                        && popup.items.len() == 1
                    {
                        self.editor.accept_completion(&self.catalog_snapshot, false);
                    }
                }
            }
            KeyCode::Char(' ') if ctrl => {
                self.editor.trigger_completion(&self.catalog_snapshot);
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
                    .refresh_completion_if_open(&self.catalog_snapshot);
            }
            KeyCode::Backspace => {
                self.editor.backspace();
                self.editor
                    .refresh_completion_if_open(&self.catalog_snapshot);
            }
            KeyCode::Delete => {
                self.editor.delete_forward();
                self.editor
                    .refresh_completion_if_open(&self.catalog_snapshot);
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
                    .auto_trigger_completion(ch, &self.catalog_snapshot);
            }
            _ => {}
        }
    }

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
        self.dispatch_sql(&submitted, None, plan_only, now_ns);
    }

    fn push_meta_error(&mut self, text: &str, message: impl Into<String>) {
        self.transcript
            .push_completed(text.to_owned(), TurnBody::Error(message.into()));
        self.status = StatusKind::Error;
        self.status_detail = "Error".to_owned();
    }

    fn handle_meta_command(&mut self, text: &str, now_ns: u64) {
        let quiet_script = self.script_depth > 0 && !self.session.settings.echo;
        let echo_text =
            if quiet_script || (self.script_depth > 0 && !history::safe_to_echo_sql(text)) {
                ""
            } else {
                text
            };
        let (command, value) = registry::parse(text);
        let Some(spec) = registry::lookup_command(&command) else {
            self.push_meta_error(
                echo_text,
                registry::unknown_command_error(&command).to_string(),
            );
            return;
        };
        match spec.id {
            CommandId::Quit => {
                self.should_quit = true;
                return;
            }
            CommandId::Clear => {
                self.transcript.clear();
                self.status_detail = "Cleared".to_owned();
                return;
            }
            CommandId::Connect => {
                if value.is_empty() {
                    self.transcript.push_completed(
                        echo_text.to_owned(),
                        TurnBody::Message(self.connection_label.clone()),
                    );
                    self.status = StatusKind::Ready;
                    return;
                }
                self.transcript.push_running(echo_text.to_owned());
                self.start_running(now_ns, "Connecting…");
                self.pending_requests.push(BackendRequest::Connect {
                    args: value.to_owned(),
                });
                return;
            }
            CommandId::Tables => {
                let pattern = registry::unquote(value).to_owned();
                self.dispatch_sql_with_echo(echo_text, "SHOW TABLES", Some(pattern), false, now_ns);
                return;
            }
            CommandId::Catalogs => {
                self.dispatch_sql_with_echo(echo_text, "SHOW CATALOGS", None, false, now_ns);
                return;
            }
            CommandId::Use => {
                if value.is_empty() {
                    self.push_meta_error(echo_text, ".use requires a catalog[.namespace] argument");
                    return;
                }
                match registry::format_use_target(value) {
                    Ok(target) => self.dispatch_sql_with_echo(
                        echo_text,
                        &format!("USE {target}"),
                        None,
                        false,
                        now_ns,
                    ),
                    Err(err) => self.push_meta_error(echo_text, err.to_string()),
                }
                return;
            }
            CommandId::Schema if value.is_empty() => {
                self.dispatch_sql_with_echo(echo_text, "SHOW TABLES", None, false, now_ns);
                return;
            }
            CommandId::Schema | CommandId::Describe | CommandId::Summarize => {
                if value.is_empty() {
                    self.push_meta_error(echo_text, format!("{} requires an argument", spec.name));
                    return;
                }
                match registry::quote_table(value) {
                    Ok(table) => {
                        let verb = if spec.id == CommandId::Summarize {
                            "SUMMARIZE"
                        } else {
                            "DESCRIBE"
                        };
                        self.dispatch_sql_with_echo(
                            echo_text,
                            &format!("{verb} {table}"),
                            None,
                            false,
                            now_ns,
                        );
                    }
                    Err(err) => self.push_meta_error(echo_text, err.to_string()),
                }
                return;
            }
            CommandId::Workspace => {
                self.dispatch_sql_with_echo(echo_text, text, None, false, now_ns);
                return;
            }
            CommandId::Settings => {
                if !value.is_empty()
                    && let Some(val) = registry::format_setting(&self.session.settings, value)
                {
                    let canonical_key = registry::lookup_setting(value).map_or(value, |s| s.key);
                    self.transcript.push_completed(
                        echo_text.to_owned(),
                        TurnBody::Message(format!("{canonical_key} = {val}")),
                    );
                    self.status = StatusKind::Ready;
                    return;
                }
                if value.is_empty() {
                    let repl_vals = registry::format_all_settings(&self.session.settings);
                    self.transcript.push_completed(
                        echo_text.to_owned(),
                        TurnBody::Message(repl_vals.trim_end().to_owned()),
                    );
                    self.status = StatusKind::Ready;
                    return;
                }
                self.dispatch_sql_with_echo(echo_text, text, None, false, now_ns);
                return;
            }
            CommandId::Read => {
                if value.is_empty() {
                    self.push_meta_error(echo_text, ".read requires an argument");
                    return;
                }
                if self.script_depth >= 16 {
                    self.push_meta_error(echo_text, ".read nesting depth exceeded (max 16)");
                    self.script_queue.clear();
                    self.script_depth = 0;
                    return;
                }
                match crate::repl::read_script(&registry::expand_path(value)) {
                    Ok(script) => {
                        let items: Vec<String> = crate::repl::split_script_entries(&script)
                            .into_iter()
                            .filter_map(|entry| match entry {
                                crate::repl::ScriptEntry::Meta(line) => Some(line),
                                crate::repl::ScriptEntry::Sql { range, expanded } => {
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
                                TurnBody::Message(format!("Reading {}", value)),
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
                return;
            }
            _ => {}
        }

        let mut buf = Vec::new();
        let mut dest = Destination::Stream(&mut buf);
        let mut noop = |_sql: &str, _mode: &ReplSettings, _out: &mut dyn std::io::Write| Ok(None);
        match self
            .session
            .submit(text, &mut dest, &mut self.history, &mut noop)
        {
            Ok(true) => self.should_quit = true,
            Ok(false) => {
                if !self.session.settings.editor.color {
                    self.theme_kind = ThemeKind::Mono;
                } else if self.theme_kind == ThemeKind::Mono && crate::repl::color_enabled() {
                    self.theme_kind = ThemeKind::StudioDark;
                }
                if command == ".cd" {
                    let cwd = std::env::current_dir().ok();
                    self.catalog
                        .update(self.catalog_snapshot.clone(), cwd.as_deref());
                }
                let output = String::from_utf8_lossy(&buf);
                let trimmed = output.trim_end();
                if !trimmed.trim().is_empty() {
                    self.transcript.push_completed(
                        echo_text.to_owned(),
                        TurnBody::Message(trimmed.to_owned()),
                    );
                } else if !quiet_script {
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
            Err(err) => self.push_meta_error(echo_text, err.to_string()),
        }
    }

    fn dispatch_sql(
        &mut self,
        sql: &str,
        table_pattern: Option<String>,
        plan_only: bool,
        now_ns: u64,
    ) {
        self.dispatch_sql_with_echo(sql, sql, table_pattern, plan_only, now_ns);
    }

    fn pump_script_queue(&mut self, now_ns: u64) {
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
                        self.dispatch_sql_with_echo(echo, &next, None, false, now_ns);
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
        now_ns: u64,
    ) {
        if self.has_inflight_request() {
            self.status_detail = "Query already running (Ctrl+C to cancel)".to_owned();
            return;
        }
        self.pending_force_expanded = crate::repl::lexer::ends_with_expanded_terminator(sql);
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

    pub(crate) fn filtered_history(&self, query: &str) -> Vec<String> {
        let needle = query.trim().to_ascii_lowercase();
        self.history
            .iter()
            .rev()
            .filter(|entry| needle.is_empty() || entry.to_ascii_lowercase().contains(&needle))
            .cloned()
            .collect()
    }

    pub fn render(&mut self, frame: &mut Frame<'_>) {
        let theme = self.theme();
        let area = frame.area();
        frame.render_widget(Block::default().style(theme.base()), area);

        let show_sidebar = self.catalog.visible && area.width >= 60;
        let (catalog_area, main_area) = if show_sidebar {
            let side_w = (area.width / 4).clamp(24, 34);
            let cols = Layout::default()
                .direction(Direction::Horizontal)
                .constraints([Constraint::Length(side_w), Constraint::Min(34)])
                .split(area);
            (Some(cols[0]), cols[1])
        } else {
            (None, area)
        };

        let composer_h = self
            .editor
            .desired_height()
            .min(main_area.height.saturating_sub(5).max(1));
        let rows = Layout::default()
            .direction(Direction::Vertical)
            .constraints([
                Constraint::Min(3),
                Constraint::Length(1),
                Constraint::Length(composer_h),
                Constraint::Length(1),
                Constraint::Length(1),
            ])
            .split(main_area);

        let transcript_area = rows[0];
        self.hitbox.catalog = catalog_area.unwrap_or_default();
        self.hitbox.transcript = transcript_area;
        self.hitbox.composer = rows[2];

        if let Some(cat_area) = catalog_area {
            self.catalog
                .render(frame, cat_area, theme, self.focus == FocusPane::Catalog);
        }

        self.transcript.render(
            frame,
            transcript_area,
            &self.live,
            self.session.settings.render.show_types,
            theme,
        );

        let cursor = self.render_composer_chrome(
            frame,
            [rows[1], rows[2], rows[3], rows[4]],
            self.focus == FocusPane::Prompt && self.modal.is_none(),
            theme,
        );

        if let Some(modal) = self.modal.clone() {
            modals::render_modal(self, frame, &modal, theme);
        } else if let Some((cx, cy)) = cursor {
            frame.set_cursor_position((cx, cy));
        }
    }

    fn render_status_bar(&self, frame: &mut Frame<'_>, area: Rect, theme: Theme) {
        let (dot, badge_text, badge_color) = match self.status {
            StatusKind::Ready => ("●", self.status_detail.clone(), theme.ok),
            StatusKind::Running => (
                "◉",
                format!("Running {}", self.live.elapsed_clock()),
                theme.brand_orange,
            ),
            StatusKind::Error => ("✕", "Error".to_owned(), theme.err),
            StatusKind::Cancelled => ("⊘", "Cancelled".to_owned(), theme.warn),
        };

        let left_conn = format!("{} ", self.connection_label);
        let status_part = format!(" {dot} {badge_text} ");
        let right_hints = if self.focus == FocusPane::Catalog {
            " ↵ Preview · i Insert · / Find · ^B Close "
        } else if self.is_running() {
            " ^C Cancel · ^O Profile · ^Q Quit "
        } else {
            " Tab Complete · ^O Inspect · ^B Catalog · ^R History · F1 Help "
        };

        let left_fixed = " ◆ ".width() + "GOOSE ".width() + left_conn.width();
        let avail_status = usize::from(area.width)
            .saturating_sub(left_fixed)
            .saturating_sub(right_hints.width());
        let clipped_status = truncate_ellipsis(&status_part, avail_status);
        let pad = usize::from(area.width)
            .saturating_sub(left_fixed)
            .saturating_sub(clipped_status.width())
            .saturating_sub(right_hints.width());

        let line = Line::from(vec![
            Span::styled(" ◆ ", theme.fg_bold(theme.brand_orange)),
            Span::styled("GOOSE ", theme.fg_bold(theme.ink)),
            Span::styled(left_conn, theme.fg(theme.info)),
            Span::styled(clipped_status, theme.fg_bold(badge_color)),
            Span::raw(" ".repeat(pad)),
            Span::styled(right_hints, theme.muted_style()),
        ]);
        frame.render_widget(
            Paragraph::new(line).style(Style::default().bg(theme.bg)),
            area,
        );
    }
}

fn contains(rect: Rect, x: u16, y: u16) -> bool {
    x >= rect.x
        && x < rect.x.saturating_add(rect.width)
        && y >= rect.y
        && y < rect.y.saturating_add(rect.height)
}
