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

//! Interactive session settings, converged dot-command planning, and piped SQL execution.

pub(crate) mod catalog;
pub(crate) mod complete;
pub(crate) mod history;
pub(crate) mod ident;
pub(crate) mod lexer;
pub(crate) mod progress;
pub(crate) mod registry;
pub(crate) mod settings;
pub(crate) mod syntax;

use std::fmt::Write as _;
use std::fs::File;
use std::io;
use std::io::BufRead;
use std::io::BufWriter;
use std::io::Read;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

pub(crate) use catalog::CatalogSnapshot;
pub(crate) use catalog::REMOTE_DISCOVERY_SQL;
use goose_control::split_sql_prefix;
use goose_control::split_sql_statement_ranges;
pub(crate) use history::path as history_path;
pub(crate) use history::safe_to_echo_sql;
pub(crate) use ident::expand_path;
pub(crate) use ident::parse_dotted_segments;
pub(crate) use ident::quote_table;
pub(crate) use ident::table_matches;
pub(crate) use progress::ProgressLine;
pub(crate) use syntax::first_sql_word;

use crate::cli::OutputFormat;
use crate::error::CliError;
use crate::output::RenderOptions;

pub const DEFAULT_HISTORY_SIZE: usize = 2_000;
pub(crate) const MAX_READ_DEPTH: usize = 16;

#[derive(Clone, PartialEq, Eq)]
pub struct EditorSettings {
    pub hints: bool,
    pub edit_mode: crate::config::EditMode,
    pub completion: crate::config::CompletionStyle,
    pub history_file: Option<PathBuf>,
    pub history_size: usize,
    pub color: bool,
}

impl EditorSettings {
    pub fn for_context(ctx: &goose_ir::GlobalContext) -> Self {
        Self {
            hints: true,
            edit_mode: Default::default(),
            completion: Default::default(),
            history_file: history_path(ctx),
            history_size: DEFAULT_HISTORY_SIZE,
            color: color_enabled(ctx),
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
    pub ai_cmd: Option<String>,
}

impl ReplSettings {
    pub(crate) fn ctx(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.render.ctx
    }

    pub(crate) fn report_time(&self, elapsed: Option<f64>) -> exn::Result<(), CliError> {
        if let Some(ms) = elapsed.filter(|_| self.timer) {
            crate::output::stderr_line(format_args!("Time: {ms:.3} ms"))?;
        }
        Ok(())
    }

    pub fn new(
        ctx: &Arc<goose_ir::GlobalContext>,
        format: OutputFormat,
        explain: bool,
        profile: bool,
        is_tty: bool,
    ) -> Self {
        let mut render = RenderOptions::new(ctx, format);
        render.max_rows = if is_tty { 40 } else { 0 };
        render.terminal = is_tty;
        Self {
            render,
            explain,
            profile,
            timer: false,
            editor: EditorSettings::for_context(ctx),
            echo: false,
            ai_cmd: None,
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

pub fn color_enabled(ctx: &goose_ir::GlobalContext) -> bool {
    ctx.env_var_os("NO_COLOR")
        .is_none_or(|value| value.is_empty())
}

fn input_error(error: impl std::fmt::Display) -> CliError {
    CliError::transport(format!("Could not read SQL input: {error}"))
}

pub fn output_error(error: io::Error) -> CliError {
    CliError::from_output(error)
}

#[cfg(feature = "test-utils")]
pub fn run(
    input: impl BufRead,
    out: impl Write,
    settings: ReplSettings,
    execute: impl FnMut(&str, &ReplSettings, &mut dyn Write) -> exn::Result<Option<f64>, CliError>,
) -> exn::Result<(), CliError> {
    run_with_ai_context(
        input,
        out,
        settings,
        || ("default".to_owned(), CatalogSnapshot::default()),
        execute,
    )
}

pub(crate) fn run_with_ai_context(
    mut input: impl BufRead,
    mut out: impl Write,
    settings: ReplSettings,
    mut ai_context: impl FnMut() -> (String, CatalogSnapshot),
    mut execute: impl FnMut(&str, &ReplSettings, &mut dyn Write) -> exn::Result<Option<f64>, CliError>,
) -> exn::Result<(), CliError> {
    let mut pending = String::new();
    let mut line = String::new();
    let interactive = settings.render.terminal;
    let history_size = settings.editor.history_size;
    let mut session = Session::new(settings, None);
    let mut history = history::ReplHistory::with_limit(history_size);
    let mut first_error = None;
    loop {
        line.clear();
        let eof = input.read_line(&mut line).map_err(input_error)? == 0;
        let result = if pending.trim().is_empty() && !eof && registry::is_meta(line.trim()) {
            pending.clear();
            session.submit(line.trim(), &mut out, &mut history, &mut execute)
        } else if pending.trim().is_empty()
            && !eof
            && let Some(prompt) = crate::tui::ai::parse_ai_prompt(line.trim())
        {
            pending.clear();
            handle_repl_ai_prompt(
                session.settings.ctx(),
                prompt,
                session.settings.ai_cmd.as_deref(),
                &mut ai_context,
                &mut out,
            )
            .map(|()| false)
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
                    session.execute_statement(&sql, 0..sql.len(), "SQL", &mut out, &mut execute);
                if let Err(error) = result {
                    if !interactive || error.is_interrupted() {
                        return Err(error);
                    }
                    record_error(&mut first_error, error, session.settings.render.json_errors)?;
                }
            }
            Ok(false)
        };
        match result {
            Ok(true) => break,
            Ok(false) => {}
            Err(error) if !interactive => return Err(error),
            Err(error) => {
                record_error(&mut first_error, error, session.settings.render.json_errors)?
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
            session.settings.render.json_errors,
        )?;
    }
    if interactive {
        Ok(())
    } else {
        first_error.map_or(Ok(()), Err)
    }
}

fn handle_repl_ai_prompt(
    ctx: &goose_ir::GlobalContext,
    prompt: &str,
    ai_cmd: Option<&str>,
    ai_context: &mut impl FnMut() -> (String, CatalogSnapshot),
    out: &mut dyn Write,
) -> exn::Result<(), CliError> {
    let resolved = ai_cmd
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .or_else(|| crate::tui::ai::configured_ai_cmd(ctx));
    if prompt.is_empty() {
        return write_message(
            out,
            &format!(
                "{}\n",
                crate::tui::ai::usage_or_setup_hint_for(ctx, resolved.as_deref())
            ),
        );
    }
    let Some(cmd) = resolved else {
        return write_message(out, &format!("{}\n", crate::tui::ai::setup_hint()));
    };
    let (catalog, snapshot) = ai_context();
    let cancel = std::sync::atomic::AtomicBool::new(false);
    let active_child = crate::tui::ai::ActiveAiChild::default();
    let sql =
        crate::tui::ai::run_ai_command(&cmd, prompt, &catalog, &snapshot, &cancel, &active_child)?;
    write_message(out, &format!("-- Suggested SQL (not executed):\n{sql}\n"))
}

fn report_repl_error(error: &CliError, json_errors: bool) -> exn::Result<(), CliError> {
    if json_errors {
        crate::output::stderr_line(format_args!(
            "{}",
            crate::diagnostic::format_agent_error(error)
        ))
    } else {
        crate::output::stderr_line(format_args!(
            "{}",
            crate::diagnostic::format_human_error(error)
        ))
    }
}

fn record_error(
    first: &mut Option<exn::Exn<CliError>>,
    error: exn::Exn<CliError>,
    json_errors: bool,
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
        report_repl_error(&error, json_errors)?;
    }
    first.get_or_insert_with(|| {
        let mut reported = (*error).clone();
        reported.reported = true;
        error.raise(reported)
    });
    Ok(())
}

fn write_message(out: &mut dyn Write, text: &str) -> exn::Result<(), CliError> {
    with_buffer(out, |writer| {
        writer
            .write_all(text.as_bytes())
            .map_err(|err| output_error(err).into())
    })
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
    fn open(ctx: &goose_ir::GlobalContext, value: &str) -> exn::Result<Self, CliError> {
        let path = ident::expand_path(ctx, value);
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

/// Converged meta-command execution plan shared by line-oriented [`run`] and the TUI workbench.
pub(crate) enum MetaPlan {
    Quit,
    Clear,
    Print {
        command: String,
        text: String,
    },
    Updated {
        command: String,
        value: String,
        changed_cwd: bool,
    },
    PerfExport {
        path: PathBuf,
        no_sql: bool,
    },
    RunSql {
        sql: String,
        table_pattern: Option<String>,
        trailing_output: Option<String>,
    },
    Connect(Option<String>),
    ReadScript {
        path: PathBuf,
        display_arg: String,
    },
}

/// Splits a script into ordered dot-command lines and SQL statements in a single O(N) forward
/// pass, preserving exact byte ranges into `script` for SQL statements so error diagnostics point
/// at the source file.
pub(crate) fn split_script_entries(script: &str) -> Vec<ScriptEntry> {
    let mut entries = Vec::new();
    let mut pos = 0usize;
    let total_len = script.len();
    let mut at_line_start = true;
    let mut decl_probe = lexer::DeclarationProbe::new();

    while pos < total_len {
        let rest = &script[pos..];
        let trimmed_rest = match lexer::strip_leading_ws_and_comments(rest) {
            Some(s) => s,
            None => {
                // Unterminated block comment: forward verbatim so SQL reports the syntax error.
                let lead = rest.len() - rest.trim_start().len();
                let trim_len = rest.trim().len();
                if trim_len > 0 {
                    entries.push(ScriptEntry::Sql {
                        range: pos + lead..pos + lead + trim_len,
                        expanded: false,
                    });
                }
                break;
            }
        };
        let skipped = &rest[..rest.len() - trimmed_rest.len()];
        at_line_start = lexer::is_at_line_start_after(skipped, at_line_start);
        pos = total_len - trimmed_rest.len();
        if pos >= total_len {
            break;
        }

        let rest = &script[pos..];
        if at_line_start {
            let first_line = lexer::split_lines_inclusive(rest).next().unwrap_or(rest);
            let first_trimmed = first_line.trim();
            if registry::is_meta(first_trimmed) {
                entries.push(ScriptEntry::Meta(first_trimmed.to_owned()));
                pos += first_line.len();
                at_line_start = true;
                continue;
            }
        }

        if decl_probe.is_declaration_at(script, pos) {
            let consumed = lexer::declaration_prefix(rest, true);
            if consumed > 0 {
                let raw = &script[pos..pos + consumed];
                let lead = raw.len() - raw.trim_start().len();
                let trim_len = raw.trim().len();
                if trim_len > 0 {
                    entries.push(ScriptEntry::Sql {
                        range: pos + lead..pos + lead + trim_len,
                        expanded: false,
                    });
                }
                at_line_start = raw.ends_with(['\n', '\r']);
                pos += consumed;
                continue;
            }
        }

        let mut scanner = lexer::SqlScanner::new(rest);
        match scanner.next_terminator() {
            Some(ev) => {
                let (end, expanded) = match ev {
                    lexer::ScanEvent::Semicolon(end) => (end, false),
                    lexer::ScanEvent::Expanded(end) => (end, true),
                };
                let body = &rest[..end];
                if !lexer::is_only_ws_or_comments(body) {
                    let lead = body.len() - body.trim_start().len();
                    let trim_len = body.trim().len();
                    entries.push(ScriptEntry::Sql {
                        range: pos + lead..pos + lead + trim_len,
                        expanded,
                    });
                }
                pos += scanner.pos;
                at_line_start = false;
            }
            None => {
                if !lexer::is_only_ws_or_comments(rest) {
                    let lead = rest.len() - rest.trim_start().len();
                    let trim_len = rest.trim().len();
                    entries.push(ScriptEntry::Sql {
                        range: pos + lead..pos + lead + trim_len,
                        expanded: false,
                    });
                }
                break;
            }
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
        output: &mut dyn Write,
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
            with_buffer(output, write)
        }
    }

    fn execute_statement(
        &mut self,
        source: &str,
        range: std::ops::Range<usize>,
        name: &str,
        output: &mut dyn Write,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
    ) -> exn::Result<(), CliError> {
        let raw = &source[range.clone()];
        let trimmed = raw.trim();
        let start = range.start + raw.len() - raw.trim_start().len();
        if lexer::looks_like_inline_meta(trimmed) {
            exn::bail!(CliError::invalid_arg(
                "Enter a dot or backslash command on its own line"
            ));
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

    /// Parses and applies local state mutations for one meta-command line, returning a converged
    /// [`MetaPlan`] that both line-oriented REPL and the TUI workbench execute uniformly.
    pub(crate) fn plan_meta(
        &mut self,
        text: &str,
        history: &mut history::ReplHistory,
    ) -> exn::Result<MetaPlan, CliError> {
        let (command, value) = registry::parse(text);
        let Some(spec) = registry::lookup_command(&command) else {
            return Err(registry::unknown_command_error(&command).into());
        };
        let missing = || CliError::invalid_arg(format!("{} requires an argument", spec.name));
        let print = |text: String| MetaPlan::Print {
            command: command.clone(),
            text,
        };
        let updated = |changed_cwd: bool| MetaPlan::Updated {
            command: command.clone(),
            value: value.to_owned(),
            changed_cwd,
        };
        match spec.id {
            registry::CommandId::Quit => Ok(MetaPlan::Quit),
            registry::CommandId::Clear => Ok(MetaPlan::Clear),
            registry::CommandId::Help => Ok(print(registry::help(value)?)),
            registry::CommandId::Config => Ok(print(settings::dispatch_repl_config(
                &self.settings,
                value,
            )?)),
            registry::CommandId::Workspace => Ok(MetaPlan::RunSql {
                sql: text.to_owned(),
                table_pattern: None,
                trailing_output: None,
            }),
            registry::CommandId::Connect => {
                let target = (!value.is_empty()).then(|| value.to_owned());
                Ok(MetaPlan::Connect(target))
            }
            registry::CommandId::Settings => {
                if !value.is_empty()
                    && let Some(val) = settings::format_setting(&self.settings, value)
                {
                    let canonical_key = registry::lookup_setting(value).map_or(value, |s| s.key);
                    return Ok(print(format!("{canonical_key} = {val}\n")));
                }
                let trailing_output = value
                    .is_empty()
                    .then(|| settings::format_all_settings(&self.settings));
                Ok(MetaPlan::RunSql {
                    sql: text.to_owned(),
                    table_pattern: None,
                    trailing_output,
                })
            }
            registry::CommandId::Catalogs => Ok(MetaPlan::RunSql {
                sql: "SHOW CATALOGS".to_owned(),
                table_pattern: None,
                trailing_output: None,
            }),
            registry::CommandId::Schemas => Ok(MetaPlan::RunSql {
                sql: "SHOW SCHEMAS".to_owned(),
                table_pattern: (!value.is_empty()).then(|| ident::unquote(value).to_owned()),
                trailing_output: None,
            }),
            registry::CommandId::Use => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                let target = ident::format_use_target(value)?;
                Ok(MetaPlan::RunSql {
                    sql: format!("USE {target}"),
                    table_pattern: None,
                    trailing_output: None,
                })
            }
            registry::CommandId::Tables => Ok(MetaPlan::RunSql {
                sql: "SHOW TABLES".to_owned(),
                table_pattern: Some(ident::unquote(value).to_owned()),
                trailing_output: None,
            }),
            registry::CommandId::Views => Ok(MetaPlan::RunSql {
                sql: "SHOW VIEWS".to_owned(),
                table_pattern: (!value.is_empty()).then(|| ident::unquote(value).to_owned()),
                trailing_output: None,
            }),
            registry::CommandId::Schema if value.is_empty() => Ok(MetaPlan::RunSql {
                sql: "SHOW TABLES".to_owned(),
                table_pattern: None,
                trailing_output: None,
            }),
            registry::CommandId::Schema
            | registry::CommandId::Describe
            | registry::CommandId::Summarize => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                let table = ident::quote_table(value)?;
                let verb = if spec.id == registry::CommandId::Summarize {
                    "SUMMARIZE"
                } else {
                    "DESCRIBE"
                };
                Ok(MetaPlan::RunSql {
                    sql: format!("{verb} {table}"),
                    table_pattern: None,
                    trailing_output: None,
                })
            }
            registry::CommandId::Read => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                Ok(MetaPlan::ReadScript {
                    path: ident::expand_path(self.settings.ctx(), value),
                    display_arg: value.to_owned(),
                })
            }
            registry::CommandId::Mode => self.plan_setting("format", value, &command, history),
            registry::CommandId::MaxRows => {
                if value.is_empty() {
                    Ok(print(format!("{}\n", self.settings.render.max_rows)))
                } else {
                    self.plan_setting("max_rows", value, &command, history)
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
                        Ok(print(format!(
                            "Expanded display is {}.\n",
                            self.settings.render.expanded.name()
                        )))
                    } else {
                        Ok(print(format!("{}\n", self.settings.render.expanded.name())))
                    }
                } else {
                    self.plan_setting("expanded", value, &command, history)
                }
            }
            registry::CommandId::NullValue => {
                self.plan_setting("null_value", value, &command, history)
            }
            registry::CommandId::Headers => self.plan_setting("headers", value, &command, history),
            registry::CommandId::Timer => self.plan_setting("timing", value, &command, history),
            registry::CommandId::Echo => self.plan_setting("echo", value, &command, history),
            registry::CommandId::Set => {
                if value.is_empty() {
                    Ok(print(settings::format_all_settings(&self.settings)))
                } else if let Some((key, raw)) =
                    value.split_once(|c: char| c == '=' || c.is_whitespace())
                {
                    let raw = raw.trim_start();
                    let rhs = raw.strip_prefix('=').unwrap_or(raw).trim();
                    self.apply_setting(key.trim(), rhs, history)?;
                    Ok(updated(false))
                } else if let Some(val) = settings::format_setting(&self.settings, value) {
                    let canonical_key = registry::lookup_setting(value).map_or(value, |s| s.key);
                    Ok(print(format!("{canonical_key} = {val}\n")))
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
                    if ident::unquote(path).is_empty() {
                        exn::bail!(CliError::invalid_arg(".perf export requires a file path"));
                    }
                    let path = ident::expand_path(self.settings.ctx(), path);
                    crate::profile::export::validate_html_path(&path)
                        .map_err(CliError::invalid_arg)?;
                    Ok(MetaPlan::PerfExport { path, no_sql })
                } else if let Some(line) = toggle(value, &mut self.settings.profile)? {
                    Ok(print(line))
                } else {
                    if !self.settings.profile {
                        self.settings.render.profile_export = None;
                        self.settings.render.no_sql = false;
                    }
                    Ok(updated(false))
                }
            }
            registry::CommandId::Explain => {
                if let Some(line) = toggle(value, &mut self.settings.explain)? {
                    Ok(print(line))
                } else {
                    Ok(updated(false))
                }
            }
            registry::CommandId::Output => {
                if value.is_empty() {
                    if let Some(file) = &self.output {
                        Ok(print(format!("{}\n", file.path.display())))
                    } else {
                        Ok(print("stdout\n".to_owned()))
                    }
                } else if value.eq_ignore_ascii_case("stdout") {
                    self.output = None;
                    Ok(updated(false))
                } else {
                    self.output = Some(OutputFile::open(self.settings.ctx(), value)?);
                    Ok(updated(false))
                }
            }
            registry::CommandId::Once => {
                if value.is_empty() {
                    return Err(missing().into());
                }
                self.once = Some(OutputFile::open(self.settings.ctx(), value)?);
                Ok(updated(false))
            }
            registry::CommandId::History => {
                if value.eq_ignore_ascii_case("clear") {
                    history::clear(history, self.history_path.as_deref())
                        .map_err(|e| history::error("clear", e))?;
                    Ok(updated(false))
                } else {
                    let count = if value.is_empty() {
                        20
                    } else {
                        settings::parse_limit(value, &[])?
                    };
                    let start = history.len().saturating_sub(count);
                    let mut out = String::new();
                    for (index, entry) in history.iter().enumerate().skip(start) {
                        writeln!(out, "{:>4}  {entry}", index + 1).expect("write to String");
                    }
                    if out.is_empty() {
                        Ok(updated(false))
                    } else {
                        Ok(print(out))
                    }
                }
            }
            registry::CommandId::Cd => {
                let path = if value.is_empty() {
                    self.settings
                        .ctx()
                        .home_dir()
                        .ok_or_else(|| CliError::invalid_arg("Home directory is unavailable"))?
                } else {
                    ident::expand_path(self.settings.ctx(), value)
                };
                std::env::set_current_dir(&path).map_err(|err| {
                    CliError::invalid_arg(format!(
                        "Could not change directory to '{}': {err}",
                        path.display()
                    ))
                })?;
                Ok(updated(true))
            }
        }
    }

    pub(crate) fn submit(
        &mut self,
        text: &str,
        output: &mut dyn Write,
        history: &mut history::ReplHistory,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
    ) -> exn::Result<bool, CliError> {
        self.submit_with_depth(text, output, history, execute, 0)
    }

    fn submit_with_depth(
        &mut self,
        text: &str,
        output: &mut dyn Write,
        history: &mut history::ReplHistory,
        execute: &mut impl FnMut(
            &str,
            &ReplSettings,
            &mut dyn Write,
        ) -> exn::Result<Option<f64>, CliError>,
        read_depth: usize,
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
                        report_repl_error(&previous, self.settings.render.json_errors)?;
                    }
                }
            }
            return first.map_or(Ok(false), Err);
        }
        match self.plan_meta(text, history)? {
            MetaPlan::Quit => return Ok(true),
            MetaPlan::Clear => {
                if self.settings.render.terminal {
                    write_message(output, "\x1b[2J\x1b[H")?;
                }
            }
            MetaPlan::Print { text, .. } => {
                write_message(output, &text)?;
            }
            MetaPlan::Updated { .. } => {}
            MetaPlan::PerfExport { path, no_sql } => {
                self.settings.render.no_sql = no_sql;
                self.settings.render.profile_export = Some(path);
                self.settings.profile = true;
            }
            MetaPlan::Connect(target) => {
                let normalized = match target {
                    Some(args) => format!(".connect {args}"),
                    None => ".connect".to_owned(),
                };
                self.execute(&normalized, None, output, execute)?;
            }
            MetaPlan::RunSql {
                sql,
                table_pattern,
                trailing_output,
            } => {
                self.execute(&sql, table_pattern.as_deref(), output, execute)?;
                if let Some(trailing) = trailing_output {
                    write_message(output, &trailing)?;
                }
            }
            MetaPlan::ReadScript { path, .. } => {
                if read_depth >= MAX_READ_DEPTH {
                    exn::bail!(CliError::invalid_arg(format!(
                        ".read nesting depth exceeded (max {MAX_READ_DEPTH})"
                    )));
                }
                let script = read_script(&path)?;
                let mut first = None;
                for entry in split_script_entries(&script) {
                    match entry {
                        ScriptEntry::Meta(line) => {
                            if self.submit_with_depth(
                                &line,
                                output,
                                history,
                                execute,
                                read_depth + 1,
                            )? {
                                return Ok(true);
                            }
                        }
                        ScriptEntry::Sql { range, expanded } => {
                            let stmt_text = &script[range.clone()];
                            let abort_on_err = crate::workspace::is_use_statement(stmt_text)
                                || lexer::looks_like_inline_meta(stmt_text);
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
                                record_error(&mut first, error, self.settings.render.json_errors)?;
                                if abort_on_err {
                                    break;
                                }
                            }
                        }
                    }
                }
                return first.map_or(Ok(false), Err);
            }
        }
        Ok(false)
    }

    fn plan_setting(
        &mut self,
        key: &str,
        value: &str,
        command: &str,
        history: &mut history::ReplHistory,
    ) -> exn::Result<MetaPlan, CliError> {
        if value.is_empty() {
            if let Some(current) = settings::format_setting(&self.settings, key) {
                return Ok(MetaPlan::Print {
                    command: command.to_owned(),
                    text: format!("{current}\n"),
                });
            }
            return Ok(MetaPlan::Updated {
                command: command.to_owned(),
                value: String::new(),
                changed_cwd: false,
            });
        }
        self.apply_setting(key, value, history)?;
        Ok(MetaPlan::Updated {
            command: command.to_owned(),
            value: value.to_owned(),
            changed_cwd: false,
        })
    }

    fn apply_setting(
        &mut self,
        key: &str,
        raw_value: &str,
        history: &mut history::ReplHistory,
    ) -> exn::Result<(), CliError> {
        let color_ok = color_enabled(self.settings.ctx());
        match settings::apply_setting(&mut self.settings, key, raw_value, color_ok)? {
            settings::SettingMutation::Applied => {}
            settings::SettingMutation::HistorySize(size) => {
                history.set_max_len(size);
            }
            settings::SettingMutation::HistoryFile(path) => {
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

fn toggle(value: &str, flag: &mut bool) -> exn::Result<Option<String>, CliError> {
    if value.is_empty() {
        return Ok(Some(format!("{}\n", if *flag { "on" } else { "off" })));
    }
    *flag = settings::parse_bool(value)?;
    Ok(None)
}
