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

//! Interactive editing and line-oriented SQL sessions.

pub(crate) mod commands;
pub(crate) use commands::expand_path;
pub(crate) use commands::quote_table;
pub(crate) mod helper;
pub(crate) mod history;
pub(crate) use history::path as history_path;
pub(crate) use history::safe_to_echo_sql;
pub const DEFAULT_HISTORY_SIZE: usize = 2_000;

#[derive(Clone, PartialEq, Eq)]
pub struct EditorSettings {
    pub hints: bool,
    pub edit_mode: crate::config::EditMode,
    pub completion: crate::config::CompletionStyle,
    pub history_file: Option<PathBuf>,
    pub history_size: usize,
    pub color: bool,
}

impl Default for EditorSettings {
    fn default() -> Self {
        Self {
            hints: true,
            edit_mode: Default::default(),
            completion: Default::default(),
            history_file: history_path(),
            history_size: DEFAULT_HISTORY_SIZE,
            color: color_enabled(),
        }
    }
}
pub(crate) mod progress;
use std::fs::File;
use std::io;
use std::io::BufRead;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

pub(crate) use commands::table_matches;
use goose_control::split_sql_prefix;
use goose_control::split_sql_statement_ranges;
pub(crate) use helper::CatalogSnapshot;
pub(crate) use helper::first_sql_word;
pub(crate) use progress::ProgressLine;
use rustyline::Editor;
use rustyline::error::ReadlineError;
use rustyline::history::History;

use crate::cli::OutputFormat;
use crate::error::CliError;
use crate::output::RenderOptions;

#[derive(Clone)]
pub struct ReplSettings {
    pub render: RenderOptions,
    pub(crate) explain: bool,
    pub(crate) profile: bool,
    pub(crate) timer: bool,
    pub(crate) editor: EditorSettings,
    pub echo: bool,
}

impl ReplSettings {
    pub(crate) fn report_time(&self, elapsed: Option<f64>) -> exn::Result<(), CliError> {
        if let Some(ms) = elapsed.filter(|_| self.timer) {
            crate::output::stderr_line(format_args!("Time: {ms:.3} ms"))?;
        }
        Ok(())
    }

    pub fn new(format: OutputFormat, explain: bool, profile: bool, is_tty: bool) -> Self {
        let mut render = RenderOptions::new(format);
        render.max_rows = if is_tty { 40 } else { 0 };
        render.terminal = is_tty;
        Self {
            render,
            explain,
            profile,
            timer: false,
            editor: Default::default(),
            echo: false,
        }
    }
}

pub(crate) fn read_script(path: &Path) -> exn::Result<String, CliError> {
    read_script_input(path, false)
}

pub(crate) fn read_script_input(path: &Path, from_stdin: bool) -> exn::Result<String, CliError> {
    let script = if from_stdin {
        let mut script = String::new();
        io::stdin()
            .lock()
            .read_to_string(&mut script)
            .map(|_| script)
    } else {
        std::fs::read_to_string(path)
    };
    script.map_err(|error| {
        CliError::invalid_arg(format!(
            "Could not read SQL file '{}': {error}",
            path.display()
        ))
        .into()
    })
}

pub struct Interrupt {
    #[cfg(unix)]
    signal: tokio::signal::unix::Signal,
    #[cfg(windows)]
    signal: tokio::signal::windows::CtrlC,
}

impl Interrupt {
    pub(crate) fn new() -> exn::Result<Self, CliError> {
        let error = |e| CliError::transport(format!("Could not listen for Ctrl-C: {e}"));
        Ok(Self {
            #[cfg(unix)]
            signal: tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
                .map_err(error)?,
            #[cfg(windows)]
            signal: tokio::signal::windows::ctrl_c().map_err(error)?,
        })
    }

    pub(crate) async fn drain(&mut self) {
        #[cfg(any(unix, windows))]
        std::future::poll_fn(|cx| {
            use std::task::Poll;
            while let Poll::Ready(Some(())) = self.signal.poll_recv(cx) {}
            Poll::Ready(())
        })
        .await;
    }

    pub(crate) async fn recv(&mut self) -> exn::Result<(), CliError> {
        #[cfg(any(unix, windows))]
        {
            self.signal.recv().await;
            Ok(())
        }
        #[cfg(not(any(unix, windows)))]
        tokio::signal::ctrl_c()
            .await
            .map_err(|e| CliError::transport(format!("Could not listen for Ctrl-C: {e}")).into())
    }
}

pub fn color_enabled() -> bool {
    goose_ir::GlobalContext::current()
        .env_var_os("NO_COLOR")
        .is_none_or(|value| value.is_empty())
}

fn input_error(error: impl std::fmt::Display) -> CliError {
    CliError::transport(format!("Could not read SQL input: {error}"))
}

pub fn output_error(error: io::Error) -> CliError {
    CliError::from_output(error)
}

pub(crate) fn run_tty(
    settings: ReplSettings,
    catalog: impl Fn() -> CatalogSnapshot,
    prompt: impl Fn() -> String,
    mut execute: impl FnMut(
        &str,
        &ReplSettings,
        &mut dyn Write,
        &mut Interrupt,
    ) -> exn::Result<Option<f64>, CliError>,
) -> exn::Result<(), CliError> {
    use std::io::IsTerminal;

    use rustyline::config::Configurer;
    let color = io::stdout().is_terminal() && settings.editor.color && color_enabled();
    let config = history::config(color, settings.editor.history_size).map_err(input_error)?;
    let repl_history = history::ReplHistory::with_config(&config);
    let mut editor = Editor::with_history(config, repl_history).map_err(input_error)?;
    let pending = std::rc::Rc::new(std::cell::RefCell::new(String::new()));
    editor.set_helper(Some(helper::GooseReplHelper::with_pending(
        catalog,
        color,
        pending.clone(),
    )));
    let path = settings.editor.history_file.clone();
    let mut session = Session::new(settings, path);
    if let Some(path) = &session.history_path
        && let Err(error) = history::load(editor.history_mut(), path)
    {
        crate::output::stderr_line(format_args!("warning: {}", history::error("load", error)))?;
        session.history_path = None;
    }

    let mut interrupt = Interrupt::new()?;
    let runtime = tokio::runtime::Handle::current();
    let mut run = |sql: &str, mode: &ReplSettings, out: &mut dyn Write| {
        runtime.block_on(interrupt.drain());
        execute(sql, mode, out, &mut interrupt)
    };
    let mut interrupted_empty = false;
    let mut previous_editor = None;
    let result = loop {
        let prefs = &session.settings.editor;
        if previous_editor.as_ref() != Some(prefs) {
            editor.set_edit_mode(prefs.edit_mode.editor());
            editor.set_completion_type(prefs.completion.completion_type());
            editor
                .set_max_history_size(prefs.history_size)
                .map_err(input_error)?;
            let color = prefs.color && color_enabled() && io::stdout().is_terminal();
            editor.set_color_mode(if color {
                rustyline::ColorMode::Enabled
            } else {
                rustyline::ColorMode::Disabled
            });
            if let Some(helper) = editor.helper_mut() {
                helper.hints_enabled = prefs.hints;
                helper.color = color;
            }
            previous_editor = Some(prefs.clone());
        }
        let prompt = if pending.borrow().is_empty() {
            prompt()
        } else {
            "   ..> ".to_owned()
        };
        match editor.readline(&prompt) {
            Ok(line) => {
                interrupted_empty = false;
                {
                    let mut buf = pending.borrow_mut();
                    buf.push_str(&line);
                    if !helper::is_complete(&buf) {
                        buf.push('\n');
                        continue;
                    }
                }
                let line = std::mem::take(&mut *pending.borrow_mut());
                if history::should_persist_history(&line)
                    && let Err(error) = editor.add_history_entry(line.as_str())
                {
                    crate::output::stderr_line(format_args!(
                        "warning: {}",
                        history::error("add to", error)
                    ))?;
                }
                match session.submit(
                    &line,
                    &mut Destination::Stdout,
                    editor.history_mut(),
                    &mut run,
                ) {
                    Ok(true) => break Ok(()),
                    Ok(false) => {}
                    Err(error) if error.is_output_error() => break Err(error),
                    Err(error) if error.is_interrupted() => {
                        Destination::Stdout.message(format_args!("\n"))?;
                    }
                    Err(error) => report_repl_error(&error, session.settings.render.agent_mode)?,
                }
            }
            Err(ReadlineError::Interrupted) => {
                let empty =
                    pending.borrow().is_empty() && editor.helper().is_none_or(|h| !h.editing.get());
                pending.borrow_mut().clear();
                if empty && interrupted_empty {
                    break Ok(());
                }
                interrupted_empty = empty;
                if let Some(h) = editor.helper() {
                    h.editing.set(false);
                }
            }
            Err(ReadlineError::Eof) => break Ok(()),
            Err(error) => break Err(input_error(error).into()),
        }
    };
    if let Some(path) = &session.history_path
        && let Err(error) = history::save(editor.history_mut(), path)
    {
        crate::output::stderr_line(format_args!("warning: {}", history::error("save", error)))?;
    }
    result
}

pub fn run(
    mut input: impl BufRead,
    mut out: impl Write,
    settings: ReplSettings,
    mut execute: impl FnMut(&str, &ReplSettings, &mut dyn Write) -> exn::Result<Option<f64>, CliError>,
) -> exn::Result<(), CliError> {
    let mut pending = String::new();
    let mut line = String::new();
    let mut session = Session::new(settings, None);
    let config =
        history::config(false, session.settings.editor.history_size).map_err(input_error)?;
    let mut history = history::ReplHistory::with_config(&config);
    let mut first_error = None;
    let mut output = Destination::Stream(&mut out);
    loop {
        line.clear();
        let eof = input.read_line(&mut line).map_err(input_error)? == 0;
        let result = if pending.trim().is_empty() && !eof && commands::is_meta(line.trim()) {
            pending.clear();
            session.submit(line.trim(), &mut output, &mut history, &mut execute)
        } else {
            pending.push_str(&line);
            let mut statements = Vec::new();
            let mut offset = 0;
            if crate::workspace::is_declaration(&pending) {
                offset = helper::declaration_prefix(&pending, eof);
                if offset > 0 {
                    statements.push(pending[..offset].trim().to_owned());
                }
            }
            if offset > 0 || !crate::workspace::is_declaration(&pending) {
                let rest = &pending[offset..];
                if helper::ends_with_expanded_terminator(rest) {
                    statements.push(rest.trim().to_owned());
                    offset = pending.len();
                } else {
                    let (sql, consumed) = split_sql_prefix(rest, eof);
                    statements.extend(sql);
                    offset += consumed;
                }
            }
            pending.drain(..offset);
            for sql in statements {
                let result =
                    session.execute_statement(&sql, 0..sql.len(), "SQL", &mut output, &mut execute);
                if let Err(error) = result {
                    if error.is_interrupted() {
                        return Err(error);
                    }
                    record_error(&mut first_error, error, session.settings.render.agent_mode)?;
                }
            }
            Ok(false)
        };
        match result {
            Ok(true) => break,
            Ok(false) => {}
            Err(error) => {
                record_error(&mut first_error, error, session.settings.render.agent_mode)?
            }
        }
        if eof {
            break;
        }
    }
    if let Err(error) = out.flush() {
        record_error(
            &mut first_error,
            output_error(error).into(),
            session.settings.render.agent_mode,
        )?;
    }
    first_error.map_or(Ok(()), Err)
}

fn report_repl_error(error: &CliError, agent_mode: bool) -> exn::Result<(), CliError> {
    if agent_mode {
        crate::output::stderr_line(format_args!(
            "{}",
            crate::diagnostic::format_agent_error(error)
        ))
    } else {
        crate::output::stderr_line(format_args!("error: {error}"))
    }
}

fn record_error(
    first: &mut Option<exn::Exn<CliError>>,
    error: exn::Exn<CliError>,
    agent_mode: bool,
) -> exn::Result<(), CliError> {
    if error.is_output_error() || error.is_interrupted() {
        // A reader that stops early ends the script but does not hide an earlier failure.
        if error.is_broken_pipe()
            && let Some(reported) = first.take()
        {
            return Err(reported);
        }
        return Err(error);
    }
    report_repl_error(&error, agent_mode)?;
    first.get_or_insert_with(|| {
        let mut reported = (*error).clone();
        reported.reported = true;
        error.raise(reported)
    });
    Ok(())
}

pub enum Destination<'a> {
    Stdout,
    Stream(&'a mut dyn Write),
}

impl Destination<'_> {
    fn with_writer(
        &mut self,
        write: impl FnOnce(&mut dyn Write) -> exn::Result<(), CliError>,
    ) -> exn::Result<(), CliError> {
        match self {
            Self::Stdout => with_buffer(io::stdout().lock(), write),
            Self::Stream(out) => with_buffer(&mut **out, write),
        }
    }

    fn message(&mut self, args: std::fmt::Arguments<'_>) -> exn::Result<(), CliError> {
        self.with_writer(|out| out.write_fmt(args).map_err(|err| output_error(err).into()))
    }
}

fn with_buffer(
    out: impl Write,
    write: impl FnOnce(&mut dyn Write) -> exn::Result<(), CliError>,
) -> exn::Result<(), CliError> {
    let mut out = BufWriter::with_capacity(64 * 1024, out);
    let result = write(&mut out);
    out.flush().map_err(output_error)?;
    result
}

pub struct OutputFile {
    pub file: File,
    pub path: PathBuf,
}

impl OutputFile {
    fn open(value: &str) -> exn::Result<Self, CliError> {
        let path = commands::expand_path(value);
        let file = File::create(&path).map_err(|err| {
            CliError::invalid_arg(format!(
                "Could not open output file '{}': {err}",
                path.display()
            ))
        })?;
        Ok(Self { file, path })
    }
}

pub struct Session {
    settings: ReplSettings,
    history_path: Option<PathBuf>,
    output: Option<OutputFile>,
    pub once: Option<OutputFile>,
}

impl Session {
    pub fn new(settings: ReplSettings, history_path: Option<PathBuf>) -> Self {
        Self {
            settings,
            history_path,
            output: None,
            once: None,
        }
    }

    pub fn execute(
        &mut self,
        sql: &str,
        table_pattern: Option<&str>,
        output: &mut Destination<'_>,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
    ) -> exn::Result<(), CliError> {
        let mut once = self.once.take();
        let file = once.as_mut().or(self.output.as_mut());
        let mut mode = self.settings.clone();
        mode.render.table_pattern = table_pattern.map(str::to_owned);
        if file.is_some() {
            mode.render.terminal = false;
        }
        let mut write = |out: &mut dyn Write| {
            if mode.echo && history::should_persist_history(sql) {
                writeln!(out, "{sql}").map_err(output_error)?;
                out.flush().map_err(output_error)?;
            }
            let elapsed = execute(sql, &mode, out)?;
            out.flush().map_err(output_error)?;
            mode.report_time(elapsed)
        };
        if let Some(file) = file {
            with_buffer(&mut file.file, write).map_err(|error| {
                if error.is_output_error() {
                    let message = format!("{error} ({})", file.path.display());
                    error.raise(CliError::transport(message))
                } else {
                    error
                }
            })
        } else if mode.render.terminal
            && mode.render.pager != crate::config::PagerMode::Off
            && matches!(output, Destination::Stdout)
        {
            let mut buf = Vec::new();
            write(&mut buf)?;
            write_maybe_paged(&buf, mode.render.pager)
        } else {
            output.with_writer(write)
        }
    }

    fn execute_statement(
        &mut self,
        source: &str,
        range: std::ops::Range<usize>,
        name: &str,
        output: &mut Destination<'_>,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
    ) -> exn::Result<(), CliError> {
        let raw = &source[range.clone()];
        let trimmed = raw.trim();
        let start = range.start + raw.len() - raw.trim_start().len();
        if trimmed.starts_with('.') {
            exn::bail!(CliError::invalid_arg("Enter a dot command on its own line"));
        }
        let (sql, force_expanded) = if helper::ends_with_expanded_terminator(trimmed) {
            (trimmed[..trimmed.len() - 2].trim_end(), true)
        } else {
            (trimmed, false)
        };
        let saved_expanded = self.settings.render.expanded;
        if force_expanded {
            self.settings.render.expanded = crate::config::ExpandedMode::On;
        }
        let result = self
            .execute(sql, None, output, execute)
            .map_err(|e| CliError::at_source(e, source, start..start + sql.len(), name));
        self.settings.render.expanded = saved_expanded;
        result
    }

    fn submit(
        &mut self,
        text: &str,
        output: &mut Destination<'_>,
        history: &mut history::ReplHistory,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
    ) -> exn::Result<bool, CliError> {
        if !commands::is_meta(text.trim()) {
            let mut first = None;
            let offset = if crate::workspace::is_declaration(text) {
                helper::declaration_prefix(text, true)
            } else {
                0
            };
            if offset > 0 {
                self.execute(text[..offset].trim(), None, output, execute)?;
            }
            let tail = &text[offset..];
            let ranges = split_sql_statement_ranges(tail);
            if ranges.is_empty() && helper::ends_with_expanded_terminator(tail) {
                self.execute_statement(text, offset..text.len(), "SQL", output, execute)?;
                return Ok(false);
            }
            for range in ranges {
                let range = range.start + offset..range.end + offset;
                if let Err(error) = self.execute_statement(text, range, "SQL", output, execute) {
                    if error.is_interrupted() || error.is_output_error() {
                        return Err(error);
                    }
                    if let Some(previous) = first.replace(error) {
                        report_repl_error(&previous, self.settings.render.agent_mode)?;
                    }
                }
            }
            return first.map_or(Ok(false), Err);
        }
        let (command, value) = commands::parse(text);
        let missing = || CliError::invalid_arg(format!("{command} requires an argument"));
        match command.as_str() {
            ".workspace" | ".settings" | ".connect" => self.execute(text, None, output, execute)?,
            ".quit" => return Ok(true),
            ".help" => output.message(format_args!("{}", commands::help(value)?))?,
            ".tables" => {
                let pattern = commands::unquote(value);
                self.execute("SHOW TABLES", Some(pattern), output, execute)?;
            }
            ".databases" => self.execute("SHOW DATABASES", None, output, execute)?,
            ".schema" if value.is_empty() => self.execute("SHOW TABLES", None, output, execute)?,
            ".schema" | ".describe" | ".summarize" => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                let table = commands::quote_table(value)?;
                let sql = if command == ".summarize" {
                    "SUMMARIZE"
                } else {
                    "DESCRIBE"
                };
                self.execute(&format!("{sql} {table}"), None, output, execute)?;
            }
            ".mode" if value.is_empty() => {
                let name = if self.settings.render.agent_table {
                    "agent-markdown".to_owned()
                } else {
                    self.settings.render.format.name()
                };
                output.message(format_args!("{name}\n"))?;
            }
            ".mode" => {
                self.settings.render.format = OutputFormat::parse(value)?;
                self.settings.render.agent_table = false;
            }
            ".maxrows" if value.is_empty() => {
                output.message(format_args!("{}\n", self.settings.render.max_rows))?
            }
            ".maxrows" => {
                self.settings.render.max_rows = parse_limit(value, &["off", "unlimited"])?
            }
            ".width" if value.is_empty() => {
                if self.settings.render.max_width == 0 {
                    output.message(format_args!("auto\n"))?;
                } else {
                    output.message(format_args!("{}\n", self.settings.render.max_width))?;
                }
            }
            ".width" => self.settings.render.max_width = parse_limit(value, &["auto"])?,
            ".maxcolwidth" if value.is_empty() => {
                if let Some(cap) = self.settings.render.max_col_width {
                    output.message(format_args!("{cap}\n"))?;
                } else {
                    output.message(format_args!("auto\n"))?;
                }
            }
            ".maxcolwidth" => {
                let cap = parse_limit(value, &["auto", "off", "unlimited"])?;
                self.settings.render.max_col_width = (cap > 0).then_some(cap);
            }
            ".expanded" if value.is_empty() => {
                // Bare `\x` toggles off <-> on (psql convention); bare `.expanded` prints current
                // mode.
                if text.trim_start().to_ascii_lowercase().starts_with("\\x") {
                    self.settings.render.expanded = match self.settings.render.expanded {
                        crate::config::ExpandedMode::Off => crate::config::ExpandedMode::On,
                        crate::config::ExpandedMode::On | crate::config::ExpandedMode::Auto => {
                            crate::config::ExpandedMode::Off
                        }
                    };
                    output.message(format_args!(
                        "Expanded display is {}.\n",
                        self.settings.render.expanded.name()
                    ))?;
                } else {
                    output.message(format_args!("{}\n", self.settings.render.expanded.name()))?;
                }
            }
            ".expanded" => {
                self.settings.render.expanded = crate::config::ExpandedMode::parse(value)?;
            }
            ".types" => toggle(value, &mut self.settings.render.show_types, output)?,
            ".pager" if value.is_empty() => {
                output.message(format_args!("{}\n", self.settings.render.pager.name()))?;
            }
            ".pager" => {
                self.settings.render.pager = crate::config::PagerMode::parse(value)?;
            }
            ".nullvalue" if value.is_empty() => {
                output.message(format_args!("{}\n", self.settings.render.human_null()))?
            }
            ".nullvalue" => {
                let v = commands::unquote(value);
                self.settings.render.null_value = if v.eq_ignore_ascii_case("default") {
                    None
                } else {
                    Some(v.to_owned())
                };
            }
            ".headers" => toggle(value, &mut self.settings.render.headers, output)?,
            ".set" if value.is_empty() => {
                let r = &self.settings.render;
                let e = &self.settings.editor;
                let max_rows = if r.max_rows == 0 {
                    "unlimited".to_owned()
                } else {
                    r.max_rows.to_string()
                };
                let max_width = if r.max_width == 0 {
                    "auto".to_owned()
                } else {
                    r.max_width.to_string()
                };
                let max_col_width = r
                    .max_col_width
                    .map_or_else(|| "auto".to_owned(), |n| n.to_string());
                let float_digits = r
                    .float_digits
                    .map_or_else(|| "auto".to_owned(), |n| n.to_string());
                let on_off = |b| if b { "on" } else { "off" };
                output.message(format_args!(
                    "format = {}\nexpanded = {}\nmax_rows = {max_rows}\nmax_width = {max_width}\nmax_col_width = {max_col_width}\nnull_value = {}\nheaders = {}\nshow_types = {}\nfloat_digits = {float_digits}\npager = {}\ntiming = {}\ncolor = {}\ncompletion = {}\nhistory_hints = {}\nedit_mode = {}\nhistory_size = {}\n",
                    r.format.name(),
                    r.expanded.name(),
                    r.human_null(),
                    on_off(r.headers),
                    on_off(r.show_types),
                    r.pager.name(),
                    on_off(self.settings.timer),
                    on_off(e.color),
                    e.completion.name(),
                    on_off(e.hints),
                    e.edit_mode.name(),
                    e.history_size,
                ))?;
            }
            ".set" => {
                let (key, raw) = value
                    .split_once(|c: char| c == '=' || c.is_whitespace())
                    .ok_or_else(|| {
                        CliError::invalid_arg(
                            "Usage: .set <key> <value> (run `.set` alone to list settings)",
                        )
                    })?;
                let raw = raw.trim_start();
                let value = commands::unquote(raw.strip_prefix('=').unwrap_or(raw).trim());
                match key.trim() {
                    "format" => {
                        self.settings.render.format = OutputFormat::parse(value)?;
                        self.settings.render.agent_table = false;
                    }
                    "expanded" => {
                        self.settings.render.expanded = crate::config::ExpandedMode::parse(value)?;
                    }
                    "max_rows" => {
                        self.settings.render.max_rows = parse_limit(value, &["off", "unlimited"])?;
                    }
                    "max_width" => {
                        self.settings.render.max_width = parse_limit(value, &["auto"])?;
                    }
                    "max_col_width" => {
                        let cap = parse_limit(value, &["auto", "off", "unlimited"])?;
                        self.settings.render.max_col_width = (cap > 0).then_some(cap);
                    }
                    "null_value" => {
                        self.settings.render.null_value = if value.eq_ignore_ascii_case("default") {
                            None
                        } else {
                            Some(value.to_owned())
                        };
                    }
                    "headers" => toggle(value, &mut self.settings.render.headers, output)?,
                    "show_types" => toggle(value, &mut self.settings.render.show_types, output)?,
                    "float_digits" => {
                        if value.eq_ignore_ascii_case("auto") || value.eq_ignore_ascii_case("off") {
                            self.settings.render.float_digits = None;
                        } else {
                            let d: usize = value.parse().map_err(|_| {
                                CliError::invalid_arg(
                                    "float_digits expects auto or an integer 0..=15",
                                )
                            })?;
                            if d > 15 {
                                exn::bail!(CliError::invalid_arg(
                                    "float_digits must be between 0 and 15"
                                ));
                            }
                            self.settings.render.float_digits = Some(d);
                        }
                    }
                    "pager" => {
                        self.settings.render.pager = crate::config::PagerMode::parse(value)?;
                    }
                    "completion" => {
                        self.settings.editor.completion =
                            crate::config::CompletionStyle::parse(value)?;
                    }
                    "timing" => toggle(value, &mut self.settings.timer, output)?,
                    "color" => {
                        toggle(value, &mut self.settings.editor.color, output)?;
                        self.settings.editor.color &= color_enabled();
                        self.settings.render.color = self.settings.editor.color;
                    }
                    "history_hints" => toggle(value, &mut self.settings.editor.hints, output)?,
                    "edit_mode" => {
                        self.settings.editor.edit_mode = crate::config::EditMode::parse(value)?;
                    }
                    "history_size" => {
                        let size = parse_limit(value, &[])?;
                        history.set_max_len(size).map_err(input_error)?;
                        self.settings.editor.history_size = size;
                    }
                    "history_file" if self.settings.render.terminal && !value.is_empty() => {
                        let path = std::path::absolute(commands::expand_path(value))
                            .map_err(input_error)?;
                        if self.history_path.as_ref() != Some(&path) {
                            let config = history::config(false, self.settings.editor.history_size)
                                .map_err(input_error)?;
                            let mut next = history::ReplHistory::with_config(&config);
                            history::load(&mut next, &path)
                                .map_err(|e| history::error("load", e))?;
                            if let Some(old) = &self.history_path {
                                history::save(history, old)
                                    .map_err(|e| history::error("save", e))?;
                            }
                            *history = next;
                            self.settings.editor.history_file = Some(path.clone());
                            self.history_path = Some(path);
                        }
                    }
                    "history_file" => exn::bail!(CliError::invalid_arg(
                        "history_file requires an interactive terminal and a path"
                    )),
                    _ => exn::bail!(CliError::invalid_arg(format!(
                        "Unknown REPL setting '{key}'"
                    ))),
                }
            }
            ".timer" => toggle(value, &mut self.settings.timer, output)?,
            ".perf" | ".profile" if value.split_whitespace().next() == Some("--export") => {
                let args = value.trim_start()["--export".len()..].trim();
                let (path, no_sql) = if args.split_whitespace().next() == Some("--no-sql") {
                    (args["--no-sql".len()..].trim_start(), true)
                } else if args.split_whitespace().last() == Some("--no-sql") {
                    (args[..args.len() - "--no-sql".len()].trim_end(), true)
                } else {
                    (args, false)
                };
                if commands::unquote(path).is_empty() {
                    exn::bail!(CliError::invalid_arg(".perf --export requires a file path"));
                }
                let path = commands::expand_path(path);
                crate::profile::export::validate_html_path(&path).map_err(CliError::invalid_arg)?;
                self.settings.render.no_sql = no_sql;
                self.settings.render.profile_export = Some(path);
                self.settings.profile = true;
            }
            ".perf" | ".profile" => {
                toggle(value, &mut self.settings.profile, output)?;
                if !self.settings.profile {
                    self.settings.render.profile_export = None;
                    self.settings.render.no_sql = false;
                }
            }
            ".explain" => toggle(value, &mut self.settings.explain, output)?,
            ".echo" => toggle(value, &mut self.settings.echo, output)?,
            ".output" if value.is_empty() => {
                if let Some(file) = &self.output {
                    output.message(format_args!("{}\n", file.path.display()))?;
                } else {
                    output.message(format_args!("stdout\n"))?;
                }
            }
            ".output" if value.eq_ignore_ascii_case("stdout") => self.output = None,
            ".output" => self.output = Some(OutputFile::open(value)?),
            ".once" if !value.is_empty() => self.once = Some(OutputFile::open(value)?),
            ".history" if value.eq_ignore_ascii_case("clear") => {
                history::clear(history, self.history_path.as_deref())
                    .map_err(|e| history::error("clear", e))?;
            }
            ".history" => {
                let count = if value.is_empty() {
                    20
                } else {
                    parse_limit(value, &[])?
                };
                let start = history.len().saturating_sub(count);
                output.with_writer(|out| {
                    for (index, entry) in history.iter().enumerate().skip(start) {
                        writeln!(out, "{:>4}  {entry}", index + 1).map_err(output_error)?;
                    }
                    Ok(())
                })?;
            }
            ".cd" => {
                let path = if value.is_empty() {
                    goose_ir::GlobalContext::current()
                        .home_dir()
                        .ok_or_else(|| CliError::invalid_arg("Home directory is unavailable"))?
                } else {
                    commands::expand_path(value)
                };
                std::env::set_current_dir(&path).map_err(|err| {
                    CliError::invalid_arg(format!(
                        "Could not change directory to '{}': {err}",
                        path.display()
                    ))
                })?;
            }
            ".read" if !value.is_empty() => {
                let path = commands::expand_path(value);
                let script = read_script(&path)?;
                for range in split_sql_statement_ranges(&script) {
                    self.execute_statement(
                        &script,
                        range,
                        &path.to_string_lossy(),
                        output,
                        execute,
                    )?;
                }
            }
            ".clear" => {
                if self.settings.render.terminal {
                    output.message(format_args!("\x1b[2J\x1b[H"))?;
                }
            }
            ".read" | ".once" => return Err(missing().into()),
            _ => {
                let message = match commands::suggest_dot(&command) {
                    Some(dotted) => {
                        format!("Unknown command '{command}'; did you mean '{dotted}'?")
                    }
                    None => format!("Unknown command '{command}'"),
                };
                return Err(CliError::invalid_arg(message).into());
            }
        }
        Ok(false)
    }
}

fn toggle(value: &str, flag: &mut bool, output: &mut Destination<'_>) -> exn::Result<(), CliError> {
    if value.is_empty() {
        return output.message(format_args!("{}\n", if *flag { "on" } else { "off" }));
    }
    *flag = match value.to_ascii_lowercase().as_str() {
        "on" | "true" => true,
        "off" | "false" => false,
        _ => return Err(CliError::invalid_arg("Expected 'on' or 'off'").into()),
    };
    Ok(())
}

fn parse_limit(value: &str, aliases: &[&str]) -> exn::Result<usize, CliError> {
    if aliases
        .iter()
        .any(|alias| value.eq_ignore_ascii_case(alias))
    {
        return Ok(0);
    }
    value
        .parse()
        .map_err(|_| CliError::invalid_arg("Expected a nonnegative integer").into())
}

fn should_page_output(buf: &[u8], mode: crate::config::PagerMode) -> bool {
    match mode {
        crate::config::PagerMode::Off => false,
        crate::config::PagerMode::On => true,
        crate::config::PagerMode::Auto => {
            let max_rows = crate::output::tty_rows(true, 24).saturating_sub(3);
            let max_cols = crate::output::tty_columns(true, false, usize::MAX);
            let text = String::from_utf8_lossy(buf);
            let mut lines = 0usize;
            for line in text.lines() {
                lines += 1;
                if lines > max_rows || visible_line_width(line) > max_cols {
                    return true;
                }
            }
            false
        }
    }
}

fn visible_line_width(line: &str) -> usize {
    use unicode_width::UnicodeWidthChar;

    let mut width = 0usize;
    let mut chars = line.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for esc in chars.by_ref() {
                if ('@'..='~').contains(&esc) {
                    break;
                }
            }
            continue;
        }
        width += UnicodeWidthChar::width(ch).unwrap_or(0);
    }
    width
}

fn pager_command() -> (String, Vec<String>) {
    let ctx = goose_ir::GlobalContext::current();
    for var in ["GOOSE_PAGER", "PAGER"] {
        if let Some(value) = ctx.env_var(var) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                let mut parts = trimmed.split_whitespace();
                if let Some(program) = parts.next() {
                    return (program.to_owned(), parts.map(str::to_owned).collect());
                }
            }
        }
    }
    ("less".to_owned(), vec!["-FRXS".to_owned()])
}

fn write_maybe_paged(buf: &[u8], mode: crate::config::PagerMode) -> exn::Result<(), CliError> {
    if should_page_output(buf, mode) {
        let (program, args) = pager_command();
        if let Ok(mut child) = std::process::Command::new(&program)
            .args(&args)
            .stdin(std::process::Stdio::piped())
            .spawn()
        {
            if let Some(mut stdin) = child.stdin.take()
                && let Err(err) = stdin.write_all(buf)
                && err.kind() != io::ErrorKind::BrokenPipe
            {
                let _ = child.wait();
                return Err(output_error(err).into());
            }
            let _ = child.wait();
            return Ok(());
        }
    }
    let mut stdout = io::stdout().lock();
    stdout.write_all(buf).map_err(output_error)?;
    stdout.flush().map_err(output_error)?;
    Ok(())
}
