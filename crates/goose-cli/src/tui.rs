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
pub(crate) mod editor;
pub(crate) mod grid;
pub(crate) mod inline_table;
pub(crate) mod modals;
pub(crate) mod plan;
pub(crate) mod telemetry;
pub(crate) mod theme;
pub(crate) mod transcript;

use std::io;
use std::io::Stdout;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
#[cfg(unix)]
use std::sync::atomic::AtomicI32;
use std::sync::atomic::Ordering;
use std::time::Duration;

use crossterm::cursor::MoveTo;
use crossterm::cursor::Show;
use crossterm::event;
use crossterm::event::DisableBracketedPaste;
use crossterm::event::EnableBracketedPaste;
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
use ratatui::backend::Backend;
use ratatui::backend::ClearType as BackendClearType;
use ratatui::backend::CrosstermBackend;
use ratatui::backend::WindowSize;
use ratatui::buffer::Cell;
use ratatui::buffer::CellWidth as _;
use ratatui::layout::Position;
use ratatui::layout::Size;
use ratatui::widgets::Paragraph;
use ratatui::widgets::Widget as _;

use crate::error::CliError;
use crate::repl::CatalogSnapshot;
use crate::repl::ReplSettings;
use crate::tui::app::BackendEvent;
use crate::tui::app::BackendRequest;
use crate::tui::app::WorkbenchApp;

const POLL_INTERVAL: Duration = Duration::from_millis(50);
const PROGRESS_INTERVAL_NS: u64 = 100_000_000;
const INITIAL_INLINE_HEIGHT: u16 = 2;

static IN_ALT_SCREEN: AtomicBool = AtomicBool::new(false);

type PanicHook = Box<dyn Fn(&std::panic::PanicHookInfo<'_>) + Sync + Send + 'static>;

/// RAII guard that prepends a panic cleanup callback to the active panic hook and restores
/// the exact previous hook on drop (including early error returns and caught unwinds).
pub struct PanicHookGuard {
    prev: Option<Arc<PanicHook>>,
}

impl PanicHookGuard {
    pub fn install(on_panic: fn()) -> Self {
        let prev = Arc::new(std::panic::take_hook());
        let hook_prev = Arc::clone(&prev);
        std::panic::set_hook(Box::new(move |info| {
            on_panic();
            hook_prev(info);
        }));
        Self { prev: Some(prev) }
    }
}

impl Drop for PanicHookGuard {
    fn drop(&mut self) {
        if let Some(prev) = self.prev.take() {
            // Drop our wrapper hook first so its `Arc` clone releases before unwrapping.
            let _ = std::panic::take_hook();
            match Arc::try_unwrap(prev) {
                Ok(original) => std::panic::set_hook(original),
                Err(shared) => std::panic::set_hook(Box::new(move |info| shared(info))),
            }
        }
    }
}

#[cfg(unix)]
static TERMINATION_SIGNAL: AtomicI32 = AtomicI32::new(0);

#[cfg(unix)]
extern "C" fn handle_termination_signal(sig: libc::c_int) {
    TERMINATION_SIGNAL.store(sig, Ordering::Relaxed);
}

#[cfg(unix)]
struct TerminationSignalGuard {
    prev_term: Option<libc::sigaction>,
    prev_hup: Option<libc::sigaction>,
}

#[cfg(unix)]
impl TerminationSignalGuard {
    fn install() -> Self {
        TERMINATION_SIGNAL.store(0, Ordering::Release);
        Self {
            prev_term: Self::install_one(libc::SIGTERM),
            prev_hup: Self::install_one(libc::SIGHUP),
        }
    }

    fn install_one(sig: libc::c_int) -> Option<libc::sigaction> {
        // SAFETY: `libc::sigaction` is a plain C struct initialized with zeros before `sigaction`.
        let mut current: libc::sigaction = unsafe { std::mem::zeroed() };
        // SAFETY: passing null `act` queries the existing disposition without mutating state.
        if unsafe { libc::sigaction(sig, std::ptr::null(), &mut current) } != 0 {
            return None;
        }
        if current.sa_sigaction == libc::SIG_IGN {
            return None;
        }
        // SAFETY: `libc::sigaction` is a plain C struct; we populate all required fields below.
        let mut action: libc::sigaction = unsafe { std::mem::zeroed() };
        action.sa_sigaction = handle_termination_signal as *const () as libc::sighandler_t;
        // SAFETY: `sa_mask` points to a valid `sigset_t` field inside `action`.
        unsafe { libc::sigemptyset(&mut action.sa_mask) };
        action.sa_flags = 0;
        let mut previous: libc::sigaction = unsafe { std::mem::zeroed() };
        // SAFETY: `handle_termination_signal` is an async-signal-safe `extern "C"` function that
        // only stores into an `AtomicI32`.
        if unsafe { libc::sigaction(sig, &action, &mut previous) } == 0 {
            Some(previous)
        } else {
            None
        }
    }
}

#[cfg(unix)]
impl Drop for TerminationSignalGuard {
    fn drop(&mut self) {
        if let Some(prev) = self.prev_term.take() {
            // SAFETY: `prev` was captured from `libc::sigaction` for `SIGTERM`.
            unsafe { libc::sigaction(libc::SIGTERM, &prev, std::ptr::null_mut()) };
        }
        if let Some(prev) = self.prev_hup.take() {
            // SAFETY: `prev` was captured from `libc::sigaction` for `SIGHUP`.
            unsafe { libc::sigaction(libc::SIGHUP, &prev, std::ptr::null_mut()) };
        }
    }
}

#[cfg(not(unix))]
struct TerminationSignalGuard;

#[cfg(not(unix))]
impl TerminationSignalGuard {
    fn install() -> Self {
        Self
    }
}

fn termination_signaled() -> bool {
    #[cfg(unix)]
    {
        TERMINATION_SIGNAL.load(Ordering::Acquire) != 0
    }
    #[cfg(not(unix))]
    {
        false
    }
}

#[cfg(unix)]
enum InputWait {
    Ready,
    Timeout,
    Interrupted,
    HungUp,
}

#[cfg(unix)]
fn stdin_has_unread_bytes() -> bool {
    let mut avail: libc::c_int = 0;
    // SAFETY: `FIONREAD` writes one `c_int` into `avail` for `STDIN_FILENO`.
    unsafe { libc::ioctl(libc::STDIN_FILENO, libc::FIONREAD, &mut avail) == 0 && avail > 0 }
}

/// Polls `STDIN_FILENO` directly before invoking `crossterm::event::poll` so `SIGTERM`/`SIGHUP`
/// interrupt the wait immediately and a closed controlling PTY (`POLLHUP` with 0 unread bytes)
/// exits cleanly instead of spinning inside crossterm's `mio` reader.
#[cfg(unix)]
fn poll_stdin(timeout: Duration) -> io::Result<InputWait> {
    let timeout_ms = timeout.as_millis().min(libc::c_int::MAX as u128) as libc::c_int;
    let mut pfd = libc::pollfd {
        fd: libc::STDIN_FILENO,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `pfd` points to one initialized `pollfd`.
    let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
    if rc < 0 {
        let err = io::Error::last_os_error();
        return if err.kind() == io::ErrorKind::Interrupted {
            Ok(InputWait::Interrupted)
        } else {
            Err(err)
        };
    }
    if rc == 0 {
        return Ok(InputWait::Timeout);
    }
    if (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0
        && !stdin_has_unread_bytes()
    {
        return Ok(InputWait::HungUp);
    }
    if (pfd.revents & libc::POLLIN) != 0 {
        Ok(InputWait::Ready)
    } else {
        Ok(InputWait::Timeout)
    }
}

fn is_terminal_disconnect(err: &io::Error) -> bool {
    if termination_signaled() || err.kind() == io::ErrorKind::BrokenPipe {
        return true;
    }
    #[cfg(unix)]
    if err.raw_os_error() == Some(libc::EIO)
        && matches!(poll_stdin(Duration::ZERO), Ok(InputWait::HungUp))
    {
        return true;
    }
    false
}

/// Wrapper around `CrosstermBackend<Stdout>` that supplies known cursor positions for inline
/// viewport init/resize/scrollback clears instead of triggering `crossterm::cursor::position`,
/// avoiding redundant DSR round-trips and crossterm's EOF spin when a controlling PTY closes.
struct SafeCrosstermBackend {
    inner: CrosstermBackend<Stdout>,
    known_cursor: Option<Position>,
}

impl SafeCrosstermBackend {
    fn new(known_cursor: Option<Position>) -> Self {
        Self {
            inner: CrosstermBackend::new(io::stdout()),
            known_cursor,
        }
    }
}

impl Backend for SafeCrosstermBackend {
    type Error = io::Error;

    fn draw<'a, I>(&mut self, content: I) -> io::Result<()>
    where
        I: Iterator<Item = (u16, u16, &'a Cell)>,
    {
        self.inner.draw(content)
    }

    fn append_lines(&mut self, n: u16) -> io::Result<()> {
        self.inner.append_lines(n)
    }

    fn hide_cursor(&mut self) -> io::Result<()> {
        self.inner.hide_cursor()
    }

    fn show_cursor(&mut self) -> io::Result<()> {
        self.inner.show_cursor()
    }

    fn get_cursor_position(&mut self) -> io::Result<Position> {
        if let Some(pos) = self.known_cursor.take() {
            return Ok(pos);
        }
        if termination_signaled() {
            return Err(io::Error::from(io::ErrorKind::Interrupted));
        }
        #[cfg(unix)]
        match poll_stdin(Duration::ZERO)? {
            InputWait::HungUp => return Err(io::Error::from(io::ErrorKind::BrokenPipe)),
            InputWait::Interrupted => return Err(io::Error::from(io::ErrorKind::Interrupted)),
            InputWait::Ready | InputWait::Timeout => {}
        }
        self.inner.get_cursor_position()
    }

    fn set_cursor_position<P: Into<Position>>(&mut self, position: P) -> io::Result<()> {
        self.inner.set_cursor_position(position)
    }

    fn clear(&mut self) -> io::Result<()> {
        self.inner.clear()
    }

    fn clear_region(&mut self, clear_type: BackendClearType) -> io::Result<()> {
        self.inner.clear_region(clear_type)
    }

    fn size(&self) -> io::Result<Size> {
        self.inner.size()
    }

    fn window_size(&mut self) -> io::Result<WindowSize> {
        self.inner.window_size()
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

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
        let _ = execute!(stdout, LeaveAlternateScreen);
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
    terminal: Terminal<SafeCrosstermBackend>,
    mode: ViewportMode,
    inline_height: u16,
}

impl TerminalSession {
    fn enter(
        ctx: &goose_ir::GlobalContext,
        color_enabled: bool,
    ) -> exn::Result<(Self, theme::ThemeKind), CliError> {
        enable_raw_mode().map_err(term_error)?;
        let probe = theme::probe_terminal(ctx, color_enabled);

        if let Err(err) = execute!(io::stdout(), EnableBracketedPaste) {
            let _ = disable_raw_mode();
            return Err(term_error(err).into());
        }

        if probe.supports_cursor_position
            && let Ok(terminal) = create_inline_terminal(
                INITIAL_INLINE_HEIGHT,
                probe.cursor_position.map(|(x, y)| Position::new(x, y)),
            )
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
        if let Err(err) = execute!(io::stdout(), EnterAlternateScreen) {
            restore_terminal_raw();
            return Err(term_error(err).into());
        }
        IN_ALT_SCREEN.store(true, Ordering::SeqCst);
        let terminal = match Terminal::new(SafeCrosstermBackend::new(None)) {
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
        let max_inline_h = term_h.saturating_sub(1).max(2);

        if app.transcript.screen_clear_requested {
            app.transcript.screen_clear_requested = false;
            execute!(io::stdout(), Clear(ClearType::All), MoveTo(0, 0))?;
            let desired = app.inline_viewport_height(max_inline_h);
            self.terminal = create_inline_terminal(desired, Some(Position::new(0, 0)))?;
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

    fn run_external_editor(&mut self, app: &mut WorkbenchApp) -> io::Result<()> {
        // Suspend TUI cleanly so `$VISUAL` / `$EDITOR` owns the controlling terminal.
        match self.mode {
            ViewportMode::Inline => {
                let top_y = self.terminal.get_frame().area().y;
                execute!(
                    io::stdout(),
                    MoveTo(0, top_y),
                    Clear(ClearType::FromCursorDown),
                    MoveTo(0, top_y)
                )?;
            }
            ViewportMode::Fullscreen => {
                if IN_ALT_SCREEN.swap(false, Ordering::SeqCst) {
                    execute!(io::stdout(), LeaveAlternateScreen)?;
                }
            }
        }
        let _ = execute!(io::stdout(), DisableBracketedPaste, Show);
        let _ = disable_raw_mode();

        let current_sql = app.editor.text();
        let edit_result = edit_sql_in_external_editor(app.ctx(), &current_sql);

        // Always restore raw mode and inline/fullscreen viewport before returning.
        enable_raw_mode()?;
        execute!(io::stdout(), EnableBracketedPaste)?;
        match self.mode {
            ViewportMode::Inline => {
                let (_, term_h) = crossterm::terminal::size().unwrap_or((100, 30));
                let max_inline_h = term_h.saturating_sub(1).max(2);
                let desired = app.inline_viewport_height(max_inline_h);
                self.terminal = create_inline_terminal(desired, None)?;
                self.inline_height = desired;
            }
            ViewportMode::Fullscreen => {
                execute!(io::stdout(), EnterAlternateScreen)?;
                IN_ALT_SCREEN.store(true, Ordering::SeqCst);
                self.terminal = Terminal::new(SafeCrosstermBackend::new(None))?;
                self.terminal.clear()?;
            }
        }

        match edit_result {
            Ok(updated) => {
                app.editor.set_text(&updated);
                app.status_detail = "Loaded from $EDITOR".to_owned();
            }
            Err(err) => {
                app.status_detail = format!("$EDITOR error: {err}");
            }
        }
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
        self.terminal = create_inline_terminal(desired_h, Some(Position::new(0, top_y)))?;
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
            // `Terminal::insert_before` calls `Terminal::clear()` solely to save/restore cursor
            // before clearing the viewport; `draw_inline_cycle` repositions the cursor on the
            // next draw, so supply the viewport origin to avoid a DSR round-trip mid-flush.
            let anchor_y = self.terminal.get_frame().area().y;
            self.terminal.backend_mut().known_cursor = Some(Position::new(0, anchor_y));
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

fn create_inline_terminal(
    height: u16,
    known_cursor: Option<Position>,
) -> io::Result<Terminal<SafeCrosstermBackend>> {
    let (_, term_h) = crossterm::terminal::size().unwrap_or((100, 30));
    let clamped = height.clamp(1, term_h.max(1));
    Terminal::with_options(
        SafeCrosstermBackend::new(known_cursor),
        TerminalOptions {
            viewport: Viewport::Inline(clamped),
        },
    )
}

fn term_error(error: io::Error) -> CliError {
    CliError::transport(format!("Terminal workbench error: {error}"))
}

fn split_editor_command(raw: &str) -> Vec<String> {
    let mut args = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        match quote {
            Some(q) if ch == q => quote = None,
            Some('"') if ch == '\\' => {
                if let Some(next) = chars.next() {
                    cur.push(next);
                }
            }
            Some(_) => cur.push(ch),
            None if ch == '\'' || ch == '"' => quote = Some(ch),
            None if ch.is_whitespace() => {
                if !cur.is_empty() {
                    args.push(std::mem::take(&mut cur));
                }
            }
            None => cur.push(ch),
        }
    }
    if !cur.is_empty() {
        args.push(cur);
    }
    args
}

/// Opens `initial_sql` in `$VISUAL` / `$EDITOR` (falling back to `vi` on Unix or `notepad` on
/// Windows) via a temporary `.sql` file and returns the edited SQL buffer.
pub fn edit_sql_in_external_editor(
    ctx: &goose_ir::GlobalContext,
    initial_sql: &str,
) -> exn::Result<String, CliError> {
    let raw_cmd = ctx
        .env_var("VISUAL")
        .filter(|s| !s.trim().is_empty())
        .or_else(|| ctx.env_var("EDITOR").filter(|s| !s.trim().is_empty()))
        .unwrap_or_else(|| {
            if cfg!(windows) {
                "notepad".to_owned()
            } else {
                "vi".to_owned()
            }
        });
    let argv = split_editor_command(&raw_cmd);
    let Some((program, extra_args)) = argv.split_first() else {
        exn::bail!(CliError::invalid_arg("Editor command is empty"));
    };
    let mut temp = tempfile::Builder::new()
        .prefix("goose-")
        .suffix(".sql")
        .tempfile()
        .map_err(|e| CliError::transport(format!("Could not create temp SQL file: {e}")))?;
    io::Write::write_all(&mut temp, initial_sql.as_bytes())
        .and_then(|()| io::Write::flush(&mut temp))
        .map_err(|e| CliError::transport(format!("Could not write temp SQL file: {e}")))?;
    let path = temp.path().to_path_buf();
    let status = std::process::Command::new(program)
        .args(extra_args)
        .arg(&path)
        .status()
        .map_err(|e| CliError::transport(format!("Could not launch editor '{program}': {e}")))?;
    if !status.success() {
        exn::bail!(CliError::transport(format!(
            "Editor '{program}' exited with status {status}"
        )));
    }
    let edited = std::fs::read_to_string(&path)
        .map_err(|e| CliError::transport(format!("Could not read edited SQL: {e}")))?;
    let trimmed = edited
        .strip_suffix("\r\n")
        .or_else(|| edited.strip_suffix('\n'))
        .unwrap_or(&edited);
    Ok(trimmed.to_owned())
}

pub(crate) fn run(
    driver: &mut dyn WorkbenchDriver,
    connection_origin: &str,
    settings: ReplSettings,
) -> exn::Result<(), CliError> {
    let ctx = Arc::clone(settings.ctx());
    let initial_label = driver.label();
    let initial_catalogs = driver.catalogs();
    let initial_snapshot = driver.catalog_snapshot();
    let color_enabled = settings.editor.color && crate::repl::color_enabled(&ctx);

    // Declare guards before entering raw mode so LIFO drop order restores terminal state first,
    // then signal dispositions, and finally the exact previous panic hook even on early errors.
    let _panic_guard = PanicHookGuard::install(restore_terminal_raw);
    let _signal_guard = TerminationSignalGuard::install();

    let (mut session, detected_theme) = TerminalSession::enter(&ctx, color_enabled)?;
    let mut app = WorkbenchApp::with_theme(
        initial_label,
        connection_origin.to_owned(),
        initial_catalogs,
        initial_snapshot,
        settings,
        detected_theme,
    );
    let mut last_progress_ns = 0u64;

    let run_result: exn::Result<(), CliError> = 'main: loop {
        if termination_signaled() {
            break 'main Ok(());
        }

        let now = ctx.monotonic_ns();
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
            if is_terminal_disconnect(&err) {
                break 'main Ok(());
            }
            break 'main Err(term_error(err).into());
        }

        if app.should_quit || termination_signaled() {
            break 'main Ok(());
        }

        // Wait up to POLL_INTERVAL for the first event, then drain all immediately queued
        // input before redrawing so multi-character bursts/pastes coalesce into one frame
        // and never collide with inline viewport DSR cursor queries.
        let mut timeout = POLL_INTERVAL;
        loop {
            if termination_signaled() {
                break 'main Ok(());
            }
            #[cfg(unix)]
            let poll_ready = {
                match poll_stdin(Duration::ZERO) {
                    Ok(InputWait::HungUp) => break 'main Ok(()),
                    Ok(InputWait::Interrupted) => {
                        if termination_signaled() {
                            break 'main Ok(());
                        }
                        break;
                    }
                    Err(err) => break 'main Err(term_error(err).into()),
                    Ok(InputWait::Ready | InputWait::Timeout) => {}
                }
                match event::poll(Duration::ZERO) {
                    Ok(true) => true,
                    Ok(false) if timeout.is_zero() => false,
                    Ok(false) => match poll_stdin(timeout) {
                        Ok(InputWait::Ready) => match event::poll(Duration::from_millis(5)) {
                            Ok(ready) => ready,
                            Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                                if termination_signaled() {
                                    break 'main Ok(());
                                }
                                break;
                            }
                            Err(err) => break 'main Err(term_error(err).into()),
                        },
                        Ok(InputWait::Timeout) => false,
                        Ok(InputWait::Interrupted) => {
                            if termination_signaled() {
                                break 'main Ok(());
                            }
                            break;
                        }
                        Ok(InputWait::HungUp) => break 'main Ok(()),
                        Err(err) => break 'main Err(term_error(err).into()),
                    },
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                        if termination_signaled() {
                            break 'main Ok(());
                        }
                        break;
                    }
                    Err(err) => break 'main Err(term_error(err).into()),
                }
            };
            #[cfg(not(unix))]
            let poll_ready = match event::poll(timeout) {
                Ok(ready) => ready,
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                    if termination_signaled() {
                        break 'main Ok(());
                    }
                    break;
                }
                Err(err) => break 'main Err(term_error(err).into()),
            };
            if !poll_ready {
                break;
            }
            match event::read() {
                Ok(Event::Key(key)) if key.kind != KeyEventKind::Release => {
                    app.handle_key(key, ctx.monotonic_ns());
                }
                Ok(Event::Paste(text)) => {
                    app.handle_paste(&text);
                }
                Ok(Event::Mouse(_))
                | Ok(Event::Resize(_, _))
                | Ok(Event::FocusGained)
                | Ok(Event::FocusLost)
                | Ok(Event::Key(_)) => {}
                Err(err) if err.kind() == io::ErrorKind::Interrupted => {
                    if termination_signaled() {
                        break 'main Ok(());
                    }
                    break;
                }
                Err(err) => break 'main Err(term_error(err).into()),
            }
            if app.should_quit || app.external_editor_requested {
                break;
            }
            timeout = Duration::ZERO;
        }

        if app.take_external_editor_request()
            && let Err(err) = session.run_external_editor(&mut app)
        {
            if is_terminal_disconnect(&err) {
                break 'main Ok(());
            }
            break 'main Err(term_error(err).into());
        }

        if app.take_cancel_request() {
            driver.cancel();
        }
        if app.should_quit || termination_signaled() {
            break 'main Ok(());
        }
        for req in app.drain_requests() {
            driver.dispatch(req);
        }
    };

    if app.is_running() {
        driver.cancel();
    }
    session.finish_cleanly(&mut app);
    app.save_history();
    drop(session);
    drop(_signal_guard);
    drop(_panic_guard);
    run_result?;
    app.exit_result()
}
