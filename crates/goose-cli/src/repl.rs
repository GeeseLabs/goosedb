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

//! Interactive session settings, dot-command dispatch, and piped SQL execution.

pub(crate) mod helper;
pub(crate) mod history;
pub(crate) use history::path as history_path;
pub(crate) use history::safe_to_echo_sql;
pub(crate) mod lexer;
pub(crate) mod progress;
pub(crate) mod registry;
use std::fs::File;
use std::io;
use std::io::BufRead;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use goose_control::split_sql_prefix;
use goose_control::split_sql_statement_ranges;
pub(crate) use helper::CatalogSnapshot;
pub(crate) use helper::first_sql_word;
pub(crate) use progress::ProgressLine;
pub(crate) use registry::expand_path;
pub(crate) use registry::quote_table;
pub(crate) use registry::table_matches;

use crate::cli::OutputFormat;
use crate::error::CliError;
use crate::output::RenderOptions;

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

#[derive(Clone)]
pub struct ReplSettings {
    pub render: RenderOptions,
    pub(crate) explain: bool,
    pub(crate) profile: bool,
    pub(crate) timer: bool,
    pub editor: EditorSettings,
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

pub fn run(
    mut input: impl BufRead,
    mut out: impl Write,
    settings: ReplSettings,
    mut execute: impl FnMut(&str, &ReplSettings, &mut dyn Write) -> exn::Result<Option<f64>, CliError>,
) -> exn::Result<(), CliError> {
    let mut pending = String::new();
    let mut line = String::new();
    let interactive = settings.render.terminal;
    let history_size = settings.editor.history_size;
    let mut session = Session::new(settings, None);
    let mut history = history::ReplHistory::with_limit(history_size);
    let mut first_error = None;
    let mut output = Destination::Stream(&mut out);
    loop {
        line.clear();
        let eof = input.read_line(&mut line).map_err(input_error)? == 0;
        let result = if pending.trim().is_empty() && !eof && registry::is_meta(line.trim()) {
            pending.clear();
            session.submit(line.trim(), &mut output, &mut history, &mut execute)
        } else {
            pending.push_str(&line);
            let mut statements = Vec::new();
            let mut offset = 0;
            if crate::workspace::is_declaration(&pending) {
                offset = lexer::declaration_prefix(&pending, eof);
                if offset > 0 {
                    statements.push(pending[..offset].trim().to_owned());
                }
            }
            if offset > 0 || !crate::workspace::is_declaration(&pending) {
                let rest = &pending[offset..];
                if lexer::ends_with_expanded_terminator(rest) {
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
                    if !interactive || error.is_interrupted() {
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
            Err(error) if !interactive => return Err(error),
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
    if !error.reported {
        report_repl_error(&error, agent_mode)?;
    }
    first.get_or_insert_with(|| {
        let mut reported = (*error).clone();
        reported.reported = true;
        error.raise(reported)
    });
    Ok(())
}

pub enum Destination<'a> {
    Stream(&'a mut dyn Write),
}

impl Destination<'_> {
    fn with_writer(
        &mut self,
        write: impl FnOnce(&mut dyn Write) -> exn::Result<(), CliError>,
    ) -> exn::Result<(), CliError> {
        match self {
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
        let path = registry::expand_path(value);
        let file = File::create(&path).map_err(|err| {
            CliError::invalid_arg(format!(
                "Could not open output file '{}': {err}",
                path.display()
            ))
        })?;
        Ok(Self { file, path })
    }
}

pub(crate) enum ScriptEntry {
    Meta(String),
    Sql {
        range: std::ops::Range<usize>,
        expanded: bool,
    },
}

/// Splits a script into ordered dot-command lines and SQL statements, preserving exact byte
/// ranges into `script` for SQL statements so error diagnostics point at the source file.
pub(crate) fn split_script_entries(script: &str) -> Vec<ScriptEntry> {
    let mut entries = Vec::new();
    let mut pending_start: Option<usize> = None;
    let mut pos = 0usize;
    let total_len = script.len();
    for line in script.split_inclusive('\n') {
        let line_start = pos;
        pos += line.len();
        let eof = pos == total_len;
        if pending_start.is_none() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with("--") {
                continue;
            }
            if registry::is_meta(trimmed) {
                entries.push(ScriptEntry::Meta(trimmed.to_owned()));
                continue;
            }
            pending_start = Some(line_start);
        }
        let start = pending_start.unwrap();
        let mut cursor = start;
        let window = &script[cursor..pos];
        if crate::workspace::is_declaration(window) {
            let consumed = lexer::declaration_prefix(window, eof);
            if consumed > 0 {
                let raw = &script[cursor..cursor + consumed];
                let lead = raw.len() - raw.trim_start().len();
                let trim_len = raw.trim().len();
                if trim_len > 0 {
                    entries.push(ScriptEntry::Sql {
                        range: cursor + lead..cursor + lead + trim_len,
                        expanded: false,
                    });
                }
                cursor += consumed;
            }
        }
        if cursor == start || !crate::workspace::is_declaration(&script[cursor..pos]) {
            let rest = &script[cursor..pos];
            if lexer::ends_with_expanded_terminator(rest) {
                let lead = rest.len() - rest.trim_start().len();
                let trimmed = rest.trim();
                let (sql, _) = lexer::strip_expanded_terminator(trimmed);
                let sql_len = sql.trim_end().len();
                if sql_len > 0 {
                    entries.push(ScriptEntry::Sql {
                        range: cursor + lead..cursor + lead + sql_len,
                        expanded: true,
                    });
                }
                cursor = pos;
            } else {
                let (stmts, consumed) = split_sql_prefix(rest, eof);
                if consumed > 0 {
                    let consumed_slice = &script[cursor..cursor + consumed];
                    for range in split_sql_statement_ranges(consumed_slice) {
                        entries.push(ScriptEntry::Sql {
                            range: cursor + range.start..cursor + range.end,
                            expanded: false,
                        });
                    }
                    let _ = stmts;
                    cursor += consumed;
                }
            }
        }
        let remaining = &script[cursor..pos];
        if remaining.trim().is_empty() {
            pending_start = None;
        } else {
            pending_start = Some(cursor);
        }
    }
    if let Some(start) = pending_start {
        let rest = &script[start..total_len];
        for slice in lexer::split_statements(rest) {
            entries.push(ScriptEntry::Sql {
                range: start + slice.range.start..start + slice.range.end,
                expanded: slice.expanded,
            });
        }
    }
    entries
}

pub struct Session {
    pub(crate) settings: ReplSettings,
    pub(crate) history_path: Option<PathBuf>,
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

    /// Writes `output` to the active `.once` or `.output` file when output redirection is active,
    /// returning the destination path so callers (e.g. TUI) can report the write instead of
    /// rendering an inline table.
    pub(crate) fn write_output_if_redirected(
        &mut self,
        output: &crate::output::QueryOutput,
        render_opts: &RenderOptions,
        explain: bool,
        profile: bool,
    ) -> exn::Result<Option<PathBuf>, CliError> {
        let mut once = self.once.take();
        let Some(file) = once.as_mut().or(self.output.as_mut()) else {
            return Ok(None);
        };
        let mut opts = render_opts.clone();
        opts.terminal = false;
        opts.color = false;
        opts.agent_table = false;
        let path = file.path.clone();
        with_buffer(&mut file.file, |out| {
            let mut sink = io::sink();
            crate::output::render_sql_output(output, &opts, explain, profile, out, &mut sink)
                .map_err(|err| output_error(err).into())
        })
        .map_err(|error| {
            if error.is_output_error() {
                let message = format!("{error} ({})", path.display());
                error.raise(CliError::transport(message))
            } else {
                error
            }
        })?;
        Ok(Some(path))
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
        let write = |out: &mut dyn Write| {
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
        let (sql, force_expanded) = lexer::strip_expanded_terminator(trimmed);
        let sql = sql.trim_end();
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

    pub(crate) fn submit(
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
        if !registry::is_meta(text.trim()) {
            let mut first = None;
            let offset = if crate::workspace::is_declaration(text) {
                lexer::declaration_prefix(text, true)
            } else {
                0
            };
            if offset > 0 {
                self.execute(text[..offset].trim(), None, output, execute)?;
            }
            let tail = &text[offset..];
            let ranges = split_sql_statement_ranges(tail);
            if ranges.is_empty() && lexer::ends_with_expanded_terminator(tail) {
                self.execute_statement(text, offset..text.len(), "SQL", output, execute)?;
                return Ok(false);
            }
            for range in ranges {
                let range = range.start + offset..range.end + offset;
                if let Err(error) = self.execute_statement(text, range, "SQL", output, execute) {
                    if !self.settings.render.terminal
                        || error.is_interrupted()
                        || error.is_output_error()
                    {
                        return Err(error);
                    }
                    if let Some(previous) = first.replace(error) {
                        report_repl_error(&previous, self.settings.render.agent_mode)?;
                    }
                }
            }
            return first.map_or(Ok(false), Err);
        }
        let (command, value) = registry::parse(text);
        let Some(spec) = registry::lookup_command(&command) else {
            return Err(registry::unknown_command_error(&command).into());
        };
        let missing = || CliError::invalid_arg(format!("{} requires an argument", spec.name));
        match spec.id {
            registry::CommandId::Workspace | registry::CommandId::Connect => {
                self.execute(text, None, output, execute)?;
            }
            registry::CommandId::Settings => {
                if !value.is_empty()
                    && let Some(val) = registry::format_setting(&self.settings, value)
                {
                    let canonical_key = registry::lookup_setting(value).map_or(value, |s| s.key);
                    output.message(format_args!("{canonical_key} = {val}\n"))?;
                } else {
                    self.execute(text, None, output, execute)?;
                    if value.is_empty() {
                        let repl_vals = registry::format_all_settings(&self.settings);
                        output.message(format_args!("{repl_vals}"))?;
                    }
                }
            }
            registry::CommandId::Config => {
                let message = crate::config::export::dispatch_repl_config(&self.settings, value)?;
                output.message(format_args!("{message}"))?;
            }
            registry::CommandId::Quit => return Ok(true),
            registry::CommandId::Help => {
                output.message(format_args!("{}", registry::help(value)?))?
            }
            registry::CommandId::Catalogs => {
                self.execute("SHOW CATALOGS", None, output, execute)?;
            }
            registry::CommandId::Use => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                let target = registry::format_use_target(value)?;
                self.execute(&format!("USE {target}"), None, output, execute)?;
            }
            registry::CommandId::Tables => {
                let pattern = registry::unquote(value);
                self.execute("SHOW TABLES", Some(pattern), output, execute)?;
            }
            registry::CommandId::Schema if value.is_empty() => {
                self.execute("SHOW TABLES", None, output, execute)?;
            }
            registry::CommandId::Schema
            | registry::CommandId::Describe
            | registry::CommandId::Summarize => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                let table = registry::quote_table(value)?;
                let verb = if spec.id == registry::CommandId::Summarize {
                    "SUMMARIZE"
                } else {
                    "DESCRIBE"
                };
                self.execute(&format!("{verb} {table}"), None, output, execute)?;
            }
            registry::CommandId::Mode => {
                self.dispatch_setting("format", value, output, history)?;
            }
            registry::CommandId::MaxRows => {
                if value.is_empty() {
                    output.message(format_args!("{}\n", self.settings.render.max_rows))?;
                } else {
                    self.dispatch_setting("max_rows", value, output, history)?;
                }
            }
            registry::CommandId::Expanded => {
                if value.is_empty() {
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
                        output
                            .message(format_args!("{}\n", self.settings.render.expanded.name()))?;
                    }
                } else {
                    self.dispatch_setting("expanded", value, output, history)?;
                }
            }
            registry::CommandId::NullValue => {
                self.dispatch_setting("null_value", value, output, history)?;
            }
            registry::CommandId::Headers => {
                self.dispatch_setting("headers", value, output, history)?;
            }
            registry::CommandId::Timer => {
                self.dispatch_setting("timing", value, output, history)?;
            }
            registry::CommandId::Echo => {
                self.dispatch_setting("echo", value, output, history)?;
            }
            registry::CommandId::Set => {
                if value.is_empty() {
                    let all = registry::format_all_settings(&self.settings);
                    output.message(format_args!("{all}"))?;
                } else if let Some((key, raw)) =
                    value.split_once(|c: char| c == '=' || c.is_whitespace())
                {
                    let raw = raw.trim_start();
                    let rhs = raw.strip_prefix('=').unwrap_or(raw).trim();
                    self.apply_setting(key.trim(), rhs, history)?;
                } else if let Some(val) = registry::format_setting(&self.settings, value) {
                    let canonical_key = registry::lookup_setting(value).map_or(value, |s| s.key);
                    output.message(format_args!("{canonical_key} = {val}\n"))?;
                } else {
                    exn::bail!(CliError::invalid_arg(format!(
                        "Unknown REPL setting '{value}'. Run `.set` to list available settings."
                    )));
                }
            }
            registry::CommandId::Perf => {
                let first = value.split_whitespace().next();
                if matches!(first, Some("export" | "--export")) {
                    let token = first.unwrap();
                    let args = value.trim_start()[token.len()..].trim();
                    let (path, no_sql) = if args.split_whitespace().next() == Some("--no-sql") {
                        (args["--no-sql".len()..].trim_start(), true)
                    } else if args.split_whitespace().last() == Some("--no-sql") {
                        (args[..args.len() - "--no-sql".len()].trim_end(), true)
                    } else {
                        (args, false)
                    };
                    if registry::unquote(path).is_empty() {
                        exn::bail!(CliError::invalid_arg(".perf export requires a file path"));
                    }
                    let path = registry::expand_path(path);
                    crate::profile::export::validate_html_path(&path)
                        .map_err(CliError::invalid_arg)?;
                    self.settings.render.no_sql = no_sql;
                    self.settings.render.profile_export = Some(path);
                    self.settings.profile = true;
                } else {
                    toggle(value, &mut self.settings.profile, output)?;
                    if !self.settings.profile {
                        self.settings.render.profile_export = None;
                        self.settings.render.no_sql = false;
                    }
                }
            }
            registry::CommandId::Explain => toggle(value, &mut self.settings.explain, output)?,
            registry::CommandId::Output => {
                if value.is_empty() {
                    if let Some(file) = &self.output {
                        output.message(format_args!("{}\n", file.path.display()))?;
                    } else {
                        output.message(format_args!("stdout\n"))?;
                    }
                } else if value.eq_ignore_ascii_case("stdout") {
                    self.output = None;
                } else {
                    self.output = Some(OutputFile::open(value)?);
                }
            }
            registry::CommandId::Once => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                self.once = Some(OutputFile::open(value)?);
            }
            registry::CommandId::History => {
                if value.eq_ignore_ascii_case("clear") {
                    history::clear(history, self.history_path.as_deref())
                        .map_err(|e| history::error("clear", e))?;
                } else {
                    let count = if value.is_empty() {
                        20
                    } else {
                        registry::parse_limit(value, &[])?
                    };
                    let start = history.len().saturating_sub(count);
                    output.with_writer(|out| {
                        for (index, entry) in history.iter().enumerate().skip(start) {
                            writeln!(out, "{:>4}  {entry}", index + 1).map_err(output_error)?;
                        }
                        Ok(())
                    })?;
                }
            }
            registry::CommandId::Cd => {
                let path = if value.is_empty() {
                    goose_ir::GlobalContext::current()
                        .home_dir()
                        .ok_or_else(|| CliError::invalid_arg("Home directory is unavailable"))?
                } else {
                    registry::expand_path(value)
                };
                std::env::set_current_dir(&path).map_err(|err| {
                    CliError::invalid_arg(format!(
                        "Could not change directory to '{}': {err}",
                        path.display()
                    ))
                })?;
            }
            registry::CommandId::Read => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                let path = registry::expand_path(value);
                let script = read_script(&path)?;
                let mut first = None;
                for entry in split_script_entries(&script) {
                    match entry {
                        ScriptEntry::Meta(line) => {
                            if self.submit(&line, output, history, execute)? {
                                return Ok(true);
                            }
                        }
                        ScriptEntry::Sql { range, expanded } => {
                            let saved_expanded = self.settings.render.expanded;
                            if expanded {
                                self.settings.render.expanded = crate::config::ExpandedMode::On;
                            }
                            let result = self.execute_statement(
                                &script,
                                range,
                                &path.to_string_lossy(),
                                output,
                                execute,
                            );
                            self.settings.render.expanded = saved_expanded;
                            if let Err(error) = result {
                                record_error(&mut first, error, self.settings.render.agent_mode)?;
                            }
                        }
                    }
                }
                return first.map_or(Ok(false), Err);
            }
            registry::CommandId::Clear => {
                if self.settings.render.terminal {
                    output.message(format_args!("\x1b[2J\x1b[H"))?;
                }
            }
        }
        Ok(false)
    }

    fn dispatch_setting(
        &mut self,
        key: &str,
        value: &str,
        output: &mut Destination<'_>,
        history: &mut history::ReplHistory,
    ) -> exn::Result<(), CliError> {
        if value.is_empty() {
            if let Some(current) = registry::format_setting(&self.settings, key) {
                output.message(format_args!("{current}\n"))?;
            }
            return Ok(());
        }
        self.apply_setting(key, value, history)
    }

    fn apply_setting(
        &mut self,
        key: &str,
        raw_value: &str,
        history: &mut history::ReplHistory,
    ) -> exn::Result<(), CliError> {
        match registry::apply_setting(&mut self.settings, key, raw_value, color_enabled())? {
            registry::SettingMutation::Applied => {}
            registry::SettingMutation::HistorySize(size) => {
                history.set_max_len(size);
            }
            registry::SettingMutation::HistoryFile(path) => {
                if self.history_path.as_ref() != Some(&path) {
                    let mut next =
                        history::ReplHistory::with_limit(self.settings.editor.history_size);
                    history::load(&mut next, &path).map_err(|e| history::error("load", e))?;
                    if let Some(old) = &self.history_path {
                        history::save(history, old).map_err(|e| history::error("save", e))?;
                    }
                    *history = next;
                    self.settings.editor.history_file = Some(path.clone());
                    self.history_path = Some(path);
                }
            }
        }
        Ok(())
    }
}

fn toggle(value: &str, flag: &mut bool, output: &mut Destination<'_>) -> exn::Result<(), CliError> {
    if value.is_empty() {
        return output.message(format_args!("{}\n", if *flag { "on" } else { "off" }));
    }
    *flag = registry::parse_bool(value)?;
    Ok(())
}
