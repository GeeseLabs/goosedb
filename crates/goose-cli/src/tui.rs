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

//! Terminal REPL workbench with default inline scrollback viewport and on-demand overlays.

pub(crate) mod app;
pub(crate) mod catalog;
pub(crate) mod editor;
pub(crate) mod grid;
pub(crate) mod modals;
pub(crate) mod plan;
pub(crate) mod telemetry;
pub(crate) mod theme;
pub(crate) mod transcript;

use std::io;
use std::io::Stdout;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crossterm::cursor::MoveTo;
use crossterm::cursor::Show;
use crossterm::event;
use crossterm::event::DisableBracketedPaste;
use crossterm::event::DisableMouseCapture;
use crossterm::event::EnableBracketedPaste;
use crossterm::event::EnableMouseCapture;
use crossterm::event::Event;
use crossterm::event::KeyEventKind;
use crossterm::execute;
use crossterm::terminal::Clear;
use crossterm::terminal::ClearType;
use crossterm::terminal::EnterAlternateScreen;
use crossterm::terminal::LeaveAlternateScreen;
use crossterm::terminal::disable_raw_mode;
use crossterm::terminal::enable_raw_mode;
use goose_dataframe::ExecutionProgressSnapshot;
use ratatui::Terminal;
use ratatui::TerminalOptions;
use ratatui::Viewport;
use ratatui::backend::CrosstermBackend;
use ratatui::buffer::CellWidth as _;
use ratatui::widgets::Paragraph;
use ratatui::widgets::Widget as _;

use crate::error::CliError;
use crate::repl::ReplSettings;
use crate::repl::helper::CatalogSnapshot;
use crate::tui::app::BackendEvent;
use crate::tui::app::BackendRequest;
use crate::tui::app::WorkbenchApp;

const POLL_INTERVAL: Duration = Duration::from_millis(50);
const PROGRESS_INTERVAL_NS: u64 = 100_000_000;
const INITIAL_INLINE_HEIGHT: u16 = 4;

static IN_ALT_SCREEN: AtomicBool = AtomicBool::new(false);

/// Backend interface driven by the TUI event loop for local and remote connections.
pub(crate) trait WorkbenchDriver {
    fn label(&self) -> String;
    fn catalogs(&self) -> Vec<String>;
    fn catalog_snapshot(&self) -> CatalogSnapshot;
    fn dispatch(&mut self, request: BackendRequest);
    fn cancel(&mut self);
    fn poll_events(&mut self) -> Vec<BackendEvent>;
    fn poll_live_progress(&self) -> Option<(ExecutionProgressSnapshot, u64)>;
}

fn restore_terminal_raw() {
    let _ = disable_raw_mode();
    let mut stdout = io::stdout();
    let _ = execute!(stdout, DisableBracketedPaste, Show);
    if IN_ALT_SCREEN.swap(false, Ordering::SeqCst) {
        let _ = execute!(stdout, DisableMouseCapture, LeaveAlternateScreen);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ViewportMode {
    /// Native terminal scrollback (`Viewport::Inline`) — never enters alternate screen.
    Inline,
    /// Fullscreen alternate-screen fallback when the terminal cannot report cursor position.
    Fullscreen,
}

struct TerminalSession {
    terminal: Terminal<CrosstermBackend<Stdout>>,
    mode: ViewportMode,
    inline_height: u16,
}

impl TerminalSession {
    fn enter(color_enabled: bool) -> exn::Result<(Self, theme::ThemeKind), CliError> {
        enable_raw_mode().map_err(term_error)?;
        let probe = theme::probe_terminal(color_enabled);

        if let Err(err) = execute!(io::stdout(), EnableBracketedPaste) {
            let _ = disable_raw_mode();
            return Err(term_error(err).into());
        }

        if probe.supports_cursor_position
            && let Ok(terminal) = create_inline_terminal(INITIAL_INLINE_HEIGHT)
        {
            return Ok((
                Self {
                    terminal,
                    mode: ViewportMode::Inline,
                    inline_height: INITIAL_INLINE_HEIGHT,
                },
                probe.theme,
            ));
        }

        // Fall back to alternate screen when DSR cursor reporting is unavailable (e.g. dumb PTY).
        if let Err(err) = execute!(io::stdout(), EnterAlternateScreen, EnableMouseCapture) {
            restore_terminal_raw();
            return Err(term_error(err).into());
        }
        IN_ALT_SCREEN.store(true, Ordering::SeqCst);
        let terminal = match Terminal::new(CrosstermBackend::new(io::stdout())) {
            Ok(t) => t,
            Err(err) => {
                restore_terminal_raw();
                return Err(term_error(err).into());
            }
        };
        Ok((
            Self {
                terminal,
                mode: ViewportMode::Fullscreen,
                inline_height: 0,
            },
            probe.theme,
        ))
    }

    fn draw_app(&mut self, app: &mut WorkbenchApp) -> io::Result<()> {
        match self.mode {
            ViewportMode::Fullscreen => {
                self.terminal.draw(|frame| app.render(frame))?;
                Ok(())
            }
            ViewportMode::Inline => self.draw_inline_cycle(app),
        }
    }

    fn draw_inline_cycle(&mut self, app: &mut WorkbenchApp) -> io::Result<()> {
        let (term_w, term_h) = crossterm::terminal::size().unwrap_or((100, 30));
        let max_inline_h = term_h.saturating_sub(1).max(4);

        if app.transcript.screen_clear_requested {
            app.transcript.screen_clear_requested = false;
            execute!(io::stdout(), Clear(ClearType::All), MoveTo(0, 0))?;
            let desired = app.inline_viewport_height(max_inline_h);
            self.terminal = create_inline_terminal(desired)?;
            self.inline_height = desired;
        }

        self.flush_scrollback(app, term_w, term_h)?;

        let desired_h = app.inline_viewport_height(max_inline_h);
        if desired_h != self.inline_height {
            self.resize_inline_viewport(desired_h)?;
        }

        self.terminal.draw(|frame| app.render_inline(frame))?;
        Ok(())
    }

    fn resize_inline_viewport(&mut self, desired_h: u16) -> io::Result<()> {
        // Anchor explicitly at the top row of the current inline viewport so growing/shrinking
        // never drifts downward or touches a single line of scrollback history above.
        let top_y = self.terminal.get_frame().area().y;
        execute!(
            io::stdout(),
            MoveTo(0, top_y),
            Clear(ClearType::FromCursorDown)
        )?;
        self.terminal = create_inline_terminal(desired_h)?;
        self.inline_height = desired_h;
        Ok(())
    }

    fn flush_scrollback(
        &mut self,
        app: &mut WorkbenchApp,
        term_w: u16,
        term_h: u16,
    ) -> io::Result<()> {
        let pending = app.take_pending_scrollback(term_w);
        if pending.is_empty() {
            return Ok(());
        }
        let max_chunk = usize::from(term_h.saturating_sub(1).max(1));
        for chunk in pending.chunks(max_chunk) {
            let h = chunk.len() as u16;
            self.terminal.insert_before(h, |buf| {
                Paragraph::new(chunk.to_vec()).render(buf.area, buf);
                // insert_before prints every cell, including blanks covered by wide glyphs.
                // Keep the buffer coordinates but emit no text for those trailing cells.
                for row in buf.content.chunks_mut(usize::from(buf.area.width.max(1))) {
                    let mut cells = row.iter_mut();
                    while let Some(cell) = cells.next() {
                        let covered = cell.cell_width().saturating_sub(1);
                        for trailing in cells.by_ref().take(usize::from(covered)) {
                            trailing.set_symbol("").set_style(cell.style());
                        }
                    }
                }
            })?;
        }
        Ok(())
    }

    fn finish_cleanly(&mut self, app: &mut WorkbenchApp) {
        if self.mode == ViewportMode::Inline {
            let (term_w, term_h) = crossterm::terminal::size().unwrap_or((100, 30));
            let _ = self.flush_scrollback(app, term_w, term_h);
            let top_y = self.terminal.get_frame().area().y;
            let _ = execute!(
                io::stdout(),
                MoveTo(0, top_y),
                Clear(ClearType::FromCursorDown),
                MoveTo(0, top_y),
                Show
            );
        }
    }
}

impl Drop for TerminalSession {
    fn drop(&mut self) {
        restore_terminal_raw();
    }
}

fn create_inline_terminal(height: u16) -> io::Result<Terminal<CrosstermBackend<Stdout>>> {
    let (_, term_h) = crossterm::terminal::size().unwrap_or((100, 30));
    let clamped = height.clamp(1, term_h.max(1));
    Terminal::with_options(
        CrosstermBackend::new(io::stdout()),
        TerminalOptions {
            viewport: Viewport::Inline(clamped),
        },
    )
}

fn term_error(error: io::Error) -> CliError {
    CliError::transport(format!("Terminal workbench error: {error}"))
}

fn now_ns() -> u64 {
    goose_ir::GlobalContext::current().monotonic_ns()
}

pub(crate) fn run(
    driver: &mut dyn WorkbenchDriver,
    connection_origin: &str,
    settings: ReplSettings,
) -> exn::Result<(), CliError> {
    let initial_label = driver.label();
    let initial_catalogs = driver.catalogs();
    let initial_snapshot = driver.catalog_snapshot();
    let cwd = std::env::current_dir().ok();
    let color_enabled = settings.editor.color && crate::repl::color_enabled();

    let prev_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        restore_terminal_raw();
        prev_hook(info);
    }));

    let (mut session, detected_theme) = TerminalSession::enter(color_enabled)?;
    let mut app = WorkbenchApp::with_theme(
        initial_label,
        connection_origin.to_owned(),
        initial_catalogs,
        initial_snapshot,
        settings,
        cwd.as_deref(),
        detected_theme,
    );
    let mut last_progress_ns = 0u64;

    let run_result: exn::Result<(), CliError> = 'main: loop {
        let now = now_ns();
        app.tick(now);

        for ev in driver.poll_events() {
            app.handle_backend_event(ev, now);
        }

        if app.is_running()
            && now.saturating_sub(last_progress_ns) >= PROGRESS_INTERVAL_NS
            && let Some((snapshot, workers)) = driver.poll_live_progress()
        {
            last_progress_ns = now;
            app.handle_backend_event(
                BackendEvent::Progress {
                    snapshot,
                    requested_workers: workers,
                },
                now,
            );
        }

        if let Err(err) = session.draw_app(&mut app) {
            break 'main Err(term_error(err).into());
        }

        if app.should_quit {
            break 'main Ok(());
        }

        // Wait up to POLL_INTERVAL for the first event, then drain all immediately queued
        // input before redrawing so multi-character bursts/pastes coalesce into one frame
        // and never collide with inline viewport DSR cursor queries.
        let mut timeout = POLL_INTERVAL;
        loop {
            match event::poll(timeout) {
                Ok(true) => match event::read() {
                    Ok(Event::Key(key)) if key.kind != KeyEventKind::Release => {
                        app.handle_key(key, now_ns());
                    }
                    Ok(Event::Mouse(mouse)) => {
                        app.handle_mouse(mouse);
                    }
                    Ok(Event::Paste(text)) => {
                        app.handle_paste(&text);
                    }
                    Ok(Event::Resize(_, _)) | Ok(Event::FocusGained) | Ok(Event::FocusLost) => {}
                    Ok(Event::Key(_)) => {}
                    Err(err) => break 'main Err(term_error(err).into()),
                },
                Ok(false) => break,
                Err(err) => break 'main Err(term_error(err).into()),
            }
            if app.should_quit {
                break;
            }
            timeout = Duration::ZERO;
        }

        if app.take_cancel_request() {
            driver.cancel();
        }
        for req in app.drain_requests() {
            driver.dispatch(req);
        }
        if app.should_quit {
            break 'main Ok(());
        }
    };

    if app.is_running() {
        driver.cancel();
    }
    session.finish_cleanly(&mut app);
    app.save_history();
    drop(session);
    let _ = std::panic::take_hook();
    run_result?;
    app.exit_result()
}
