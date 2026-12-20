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

//! Single declarative registry for REPL meta-commands and session settings.
//!
//! Help output, dispatch, tab-completion, and typo suggestions all read from [`COMMANDS`] and
//! [`SETTINGS`] so they can never drift.

use std::fmt::Write as _;
use std::path::PathBuf;

use crate::cli::OutputFormat;
use crate::config::CompletionStyle;
use crate::config::EditMode;
use crate::config::ExpandedMode;
use crate::config::PagerMode;
use crate::error::CliError;
use crate::repl::ReplSettings;

/// Logical grouping shown in `.help`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandCategory {
    Catalog,
    Workspace,
    Execution,
    Display,
    Session,
}

impl CommandCategory {
    pub const ALL: [Self; 5] = [
        Self::Catalog,
        Self::Workspace,
        Self::Execution,
        Self::Display,
        Self::Session,
    ];

    pub const fn heading(self) -> &'static str {
        match self {
            Self::Catalog => "Catalog & Exploration",
            Self::Workspace => "Workspace & Connection",
            Self::Execution => "Execution & I/O",
            Self::Display => "Display",
            Self::Session => "Session",
        }
    }
}

/// Argument completion strategy declared directly on each [`CommandSpec`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArgCompleter {
    None,
    Catalog,
    Table,
    Command,
    Setting,
    Format,
    Path { allow_stdout: bool },
    Values(&'static [&'static str]),
}

/// Typed dispatch identifier for every canonical REPL meta-command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandId {
    Catalogs,
    Use,
    Tables,
    Schema,
    Describe,
    Summarize,
    Workspace,
    Connect,
    Read,
    Output,
    Once,
    Cd,
    Explain,
    Perf,
    Mode,
    Expanded,
    Headers,
    Timer,
    Pager,
    MaxRows,
    NullValue,
    Set,
    Settings,
    History,
    Clear,
    Help,
    Quit,
}

/// Declarative specification for one REPL meta-command.
#[derive(Clone, Copy, Debug)]
pub struct CommandSpec {
    pub id: CommandId,
    pub name: &'static str,
    pub aliases: &'static [&'static str],
    pub category: CommandCategory,
    pub usage: &'static str,
    pub summary: &'static str,
    pub completer: ArgCompleter,
    pub accepts_args: bool,
    pub requires_arg: bool,
}

impl CommandSpec {
    const fn required(mut self) -> Self {
        self.requires_arg = true;
        self
    }
}

const fn cmd(
    id: CommandId,
    name: &'static str,
    aliases: &'static [&'static str],
    category: CommandCategory,
    usage: &'static str,
    summary: &'static str,
    completer: ArgCompleter,
) -> CommandSpec {
    CommandSpec {
        id,
        name,
        aliases,
        category,
        usage,
        summary,
        completer,
        accepts_args: !matches!(completer, ArgCompleter::None),
        requires_arg: false,
    }
}

const ON_OFF: &[&str] = &["on", "off"];
const EXPANDED_CHOICES: &[&str] = &["off", "on", "auto"];
const PAGER_CHOICES: &[&str] = &["off", "auto", "on"];

/// Single source of truth for all REPL meta-commands.
pub const COMMANDS: &[CommandSpec] = &[
    // Catalog & exploration
    cmd(
        CommandId::Catalogs,
        ".catalogs",
        &["\\l"],
        CommandCategory::Catalog,
        ".catalogs",
        "List active catalogs",
        ArgCompleter::None,
    ),
    cmd(
        CommandId::Use,
        ".use",
        &[],
        CommandCategory::Catalog,
        ".use <catalog[.ns]>",
        "Switch active catalog or namespace (SQL `USE`)",
        ArgCompleter::Catalog,
    )
    .required(),
    cmd(
        CommandId::Tables,
        ".tables",
        &["\\dt"],
        CommandCategory::Catalog,
        ".tables [pattern]",
        "List tables, optionally filtered without regard to case",
        ArgCompleter::Table,
    ),
    cmd(
        CommandId::Schema,
        ".schema",
        &["\\d"],
        CommandCategory::Catalog,
        ".schema [table]",
        "Show the schema of a table or list tables",
        ArgCompleter::Table,
    ),
    cmd(
        CommandId::Describe,
        ".describe",
        &[],
        CommandCategory::Catalog,
        ".describe <target>",
        "Describe a table or file",
        ArgCompleter::Table,
    )
    .required(),
    cmd(
        CommandId::Summarize,
        ".summarize",
        &[],
        CommandCategory::Catalog,
        ".summarize <target>",
        "Summarize column statistics for a table",
        ArgCompleter::Table,
    )
    .required(),
    // Workspace & target
    cmd(
        CommandId::Workspace,
        ".workspace",
        &[],
        CommandCategory::Workspace,
        ".workspace [show|init [path]|load <file>|save [path]|reset]",
        "Inspect, load, save, or reset the workspace",
        ArgCompleter::Values(&["show", "init", "load", "save", "reset"]),
    ),
    cmd(
        CommandId::Connect,
        ".connect",
        &[],
        CommandCategory::Workspace,
        ".connect [target|local] [--token <token>|--token-file <path>]",
        "Open a local database or connect to an HTTP coordinator",
        ArgCompleter::Values(&["local"]),
    ),
    // Execution & I/O
    cmd(
        CommandId::Read,
        ".read",
        &["\\i"],
        CommandCategory::Execution,
        ".read <path>",
        "Execute a SQL script file",
        ArgCompleter::Path {
            allow_stdout: false,
        },
    )
    .required(),
    cmd(
        CommandId::Output,
        ".output",
        &[],
        CommandCategory::Execution,
        ".output [path|stdout]",
        "Set or show the result destination",
        ArgCompleter::Path { allow_stdout: true },
    ),
    cmd(
        CommandId::Once,
        ".once",
        &[],
        CommandCategory::Execution,
        ".once <path>",
        "Write the next statement result to a file",
        ArgCompleter::Path {
            allow_stdout: false,
        },
    )
    .required(),
    cmd(
        CommandId::Cd,
        ".cd",
        &[],
        CommandCategory::Execution,
        ".cd [path]",
        "Change the working directory",
        ArgCompleter::Path {
            allow_stdout: false,
        },
    ),
    cmd(
        CommandId::Explain,
        ".explain",
        &[],
        CommandCategory::Execution,
        ".explain [on|off]",
        "Toggle query plan display",
        ArgCompleter::Values(ON_OFF),
    ),
    cmd(
        CommandId::Perf,
        ".perf",
        &[],
        CommandCategory::Execution,
        ".perf [on|off|export [--no-sql] <file>]",
        "Toggle or export operator performance profiles",
        ArgCompleter::Values(&["on", "off", "export"]),
    ),
    // Display quick-toggles (delegating to ReplSettings)
    cmd(
        CommandId::Mode,
        ".mode",
        &[],
        CommandCategory::Display,
        ".mode [format]",
        "Set or show the output format (`.set format`)",
        ArgCompleter::Format,
    ),
    cmd(
        CommandId::Expanded,
        ".expanded",
        &["\\x"],
        CommandCategory::Display,
        ".expanded [off|on|auto]",
        "Set or show expanded single-row card display (\\x toggles, \\G one-shot)",
        ArgCompleter::Values(EXPANDED_CHOICES),
    ),
    cmd(
        CommandId::Headers,
        ".headers",
        &[],
        CommandCategory::Display,
        ".headers [on|off]",
        "Show or hide column headers (`.set headers`)",
        ArgCompleter::Values(ON_OFF),
    ),
    cmd(
        CommandId::Timer,
        ".timer",
        &["\\timing"],
        CommandCategory::Display,
        ".timer [on|off]",
        "Show or hide statement timing (`.set timing`)",
        ArgCompleter::Values(ON_OFF),
    ),
    cmd(
        CommandId::Pager,
        ".pager",
        &[],
        CommandCategory::Display,
        ".pager [off|auto|on]",
        "Set or show terminal pager mode (`.set pager`)",
        ArgCompleter::Values(PAGER_CHOICES),
    ),
    cmd(
        CommandId::MaxRows,
        ".maxrows",
        &[],
        CommandCategory::Display,
        ".maxrows [n|off]",
        "Set or show the row limit for human-readable output (`.set max_rows`)",
        ArgCompleter::Values(&["off", "unlimited"]),
    ),
    cmd(
        CommandId::NullValue,
        ".nullvalue",
        &[],
        CommandCategory::Display,
        ".nullvalue [str|default]",
        "Set or show the display text for NULL (`.set null_value`)",
        ArgCompleter::Values(&["default"]),
    ),
    // Session control
    cmd(
        CommandId::Set,
        ".set",
        &[],
        CommandCategory::Session,
        ".set [key [value]]",
        "Show or change a REPL setting for this session",
        ArgCompleter::Setting,
    ),
    cmd(
        CommandId::Settings,
        ".settings",
        &[],
        CommandCategory::Session,
        ".settings [key]",
        "Show current REPL and workspace settings",
        ArgCompleter::Setting,
    ),
    cmd(
        CommandId::History,
        ".history",
        &[],
        CommandCategory::Session,
        ".history [n|clear]",
        "Show recent entries or clear history",
        ArgCompleter::Values(&["clear"]),
    ),
    cmd(
        CommandId::Clear,
        ".clear",
        &["clear"],
        CommandCategory::Session,
        ".clear",
        "Clear the terminal screen",
        ArgCompleter::None,
    ),
    cmd(
        CommandId::Help,
        ".help",
        &["\\?", "help", "?"],
        CommandCategory::Session,
        ".help [cmd]",
        "Show command help",
        ArgCompleter::Command,
    ),
    cmd(
        CommandId::Quit,
        ".quit",
        &["\\q", ".q", "exit", "quit"],
        CommandCategory::Session,
        ".quit",
        "Exit the session (.q, \\q, exit, quit)",
        ArgCompleter::None,
    ),
];

/// Declarative specification for one unified `.set` / `.settings` key.
#[derive(Clone, Copy, Debug)]
pub struct SettingSpec {
    pub key: &'static str,
    pub summary: &'static str,
    pub value_choices: &'static [&'static str],
}

const fn setting(
    key: &'static str,
    summary: &'static str,
    value_choices: &'static [&'static str],
) -> SettingSpec {
    SettingSpec {
        key,
        summary,
        value_choices,
    }
}

/// Single source of truth for all unified REPL settings.
pub const SETTINGS: &[SettingSpec] = &[
    setting(
        "format",
        "Output format (box, table, markdown, csv, tsv, json, jsonl, ...)",
        &[],
    ),
    setting(
        "expanded",
        "Expanded single-row card display",
        EXPANDED_CHOICES,
    ),
    setting(
        "max_rows",
        "Maximum rows shown in human-readable output",
        &["off", "unlimited", "40"],
    ),
    setting("max_width", "Maximum display width in columns", &["auto"]),
    setting(
        "max_col_width",
        "Maximum display width per column",
        &["auto", "off"],
    ),
    setting(
        "null_value",
        "Display string rendered for NULL values",
        &["default"],
    ),
    setting("headers", "Show or hide column headers", ON_OFF),
    setting("show_types", "Show or hide column type subtitles", ON_OFF),
    setting(
        "float_digits",
        "Decimal precision for floating-point values (auto or 0..=15)",
        &["auto"],
    ),
    setting("pager", "Terminal pager mode", PAGER_CHOICES),
    setting("timing", "Print elapsed time after each statement", ON_OFF),
    setting("echo", "Echo SQL statements before executing them", ON_OFF),
    setting("color", "Enable or disable colored terminal output", ON_OFF),
    setting(
        "edit_mode",
        "Keybinding mode for the prompt editor",
        &["emacs", "vi"],
    ),
    setting(
        "completion",
        "Tab-completion cycling behavior",
        &["list", "circular"],
    ),
    setting(
        "history_hints",
        "Show inline ghost hints from command history",
        ON_OFF,
    ),
    setting(
        "history_size",
        "Maximum number of history entries retained",
        &[],
    ),
    setting(
        "history_file",
        "Path to persistent history file (interactive terminal)",
        &[],
    ),
];

/// Looks up a command by canonical name or any registered alias (case-insensitive).
pub fn lookup_command(token: &str) -> Option<&'static CommandSpec> {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        return None;
    }
    COMMANDS.iter().find(|spec| {
        spec.name.eq_ignore_ascii_case(trimmed)
            || spec
                .aliases
                .iter()
                .any(|alias| alias.eq_ignore_ascii_case(trimmed))
    })
}

/// Looks up a setting spec by key (case-insensitive).
pub fn lookup_setting(key: &str) -> Option<&'static SettingSpec> {
    let trimmed = key.trim();
    SETTINGS
        .iter()
        .find(|spec| spec.key.eq_ignore_ascii_case(trimmed))
}

/// Returns completion options for a setting key.
pub fn setting_value_choices(key: &str) -> &'static [&'static str] {
    if key.eq_ignore_ascii_case("format") {
        return OutputFormat::names();
    }
    lookup_setting(key).map_or(&[], |spec| spec.value_choices)
}

/// Returns true when `key` has predefined completion choices.
pub fn setting_has_choices(key: &str) -> bool {
    !setting_value_choices(key).is_empty()
}

/// Resolves `command` (canonical or alias) to its canonical name, or returns the original token.
pub fn canonical(command: &str) -> &str {
    lookup_command(command).map_or(command, |spec| spec.name)
}

/// Returns the one-line summary for a command or alias.
pub fn description(name: &str) -> Option<&'static str> {
    lookup_command(name).map(|spec| spec.summary)
}

/// Iterates over every canonical command name and slash alias (for completion and help).
pub fn command_tokens() -> impl Iterator<Item = &'static str> {
    COMMANDS.iter().flat_map(|spec| {
        std::iter::once(spec.name).chain(
            spec.aliases
                .iter()
                .copied()
                .filter(|alias| alias.starts_with(['.', '\\'])),
        )
    })
}

/// Returns true when a single-line input starts with a meta-command token.
pub fn is_meta(line: &str) -> bool {
    if line.contains(['\r', '\n']) {
        return false;
    }
    let value = trim_command(line);
    if value.starts_with(['.', '\\']) {
        return true;
    }
    lookup_command(value).is_some()
}

pub(crate) fn trim_command(line: &str) -> &str {
    let line = line.trim();
    line.strip_suffix(';').unwrap_or(line).trim_end()
}

/// Parses a meta-command line into `(canonical_command_name, trimmed_args)`.
pub fn parse(line: &str) -> (String, &str) {
    let trimmed = trim_command(line);
    let (command, args) = trimmed
        .split_once(char::is_whitespace)
        .unwrap_or((trimmed, ""));
    let lower = command.to_ascii_lowercase();
    (canonical(&lower).to_owned(), args.trim())
}

/// Suggests the closest registered command name for an unrecognized command token.
pub fn suggest_command(input: &str) -> Option<&'static str> {
    let needle = input.trim().to_ascii_lowercase();
    if needle.is_empty() {
        return None;
    }
    let mut best: Option<(usize, &'static str)> = None;
    for spec in COMMANDS {
        for candidate in std::iter::once(spec.name).chain(spec.aliases.iter().copied()) {
            let dist = edit_distance(&needle, &candidate.to_ascii_lowercase());
            if dist <= 2 && best.is_none_or(|(b, _)| dist < b) {
                best = Some((dist, spec.name));
            }
        }
    }
    best.map(|(_, name)| name)
}

/// Formats an "Unknown command" error with a typo suggestion when one is close.
pub fn unknown_command_error(command: &str) -> CliError {
    match suggest_command(command) {
        Some(suggestion) => CliError::invalid_arg(format!(
            "Unknown command '{command}'. Did you mean '{suggestion}'?"
        )),
        None => CliError::invalid_arg(format!(
            "Unknown command '{command}'. Run `.help` to list available commands."
        )),
    }
}

/// Renders either the full categorized `.help` overview or detailed help for one command/alias.
pub fn help(topic: &str) -> exn::Result<String, CliError> {
    let topic = topic.trim();
    if !topic.is_empty() {
        let spec = lookup_command(topic)
            .or_else(|| {
                if !topic.starts_with(['.', '\\']) {
                    lookup_command(&format!(".{topic}"))
                } else {
                    None
                }
            })
            .ok_or_else(|| unknown_command_error(topic))?;
        let mut out = String::new();
        writeln!(out, "{}", spec.usage).expect("write to String");
        writeln!(out, "  {}", spec.summary).expect("write to String");
        if !spec.aliases.is_empty() {
            writeln!(out, "  Aliases: {}", spec.aliases.join(", ")).expect("write to String");
        }
        if spec.id == CommandId::Mode {
            writeln!(out, "  Formats: {}", OutputFormat::names().join(", "))
                .expect("write to String");
        } else if spec.id == CommandId::Set {
            let keys: Vec<&str> = SETTINGS.iter().map(|s| s.key).collect();
            writeln!(out, "  Keys: {}", keys.join(", ")).expect("write to String");
        }
        return Ok(out);
    }

    let mut text = String::new();
    for category in CommandCategory::ALL {
        writeln!(text, "{}", category.heading()).expect("write to String");
        for spec in COMMANDS.iter().filter(|c| c.category == category) {
            writeln!(text, "  {:<32} {}", spec.usage, spec.summary).expect("write to String");
        }
    }

    let slash_aliases: Vec<String> = COMMANDS
        .iter()
        .flat_map(|spec| {
            spec.aliases
                .iter()
                .filter(|a| a.starts_with('\\'))
                .map(move |a| format!("{a} {}", spec.name))
        })
        .collect();
    writeln!(text, "\nShortcuts\n  {}", slash_aliases.join("   ")).expect("write to String");
    writeln!(
        text,
        "\n.help <command> shows detailed usage for any command or shortcut."
    )
    .expect("write to String");
    text.push_str(concat!(
        "\nSamples\n",
        "  SELECT * FROM sample_datasets()\n",
        "  SELECT * FROM sample_queries('telemetry')\n",
        "  CALL sample_query('tpch', 6); SELECT * FROM sample.market.trades LIMIT 5;\n",
        "  CALL load_sample('tpch', sf = 0.01) materializes TPC-H tables in a writable warehouse or standalone session.\n",
    ));
    Ok(text)
}

/// Formats one REPL setting value from [`ReplSettings`].
pub fn format_setting(settings: &ReplSettings, key: &str) -> Option<String> {
    let r = &settings.render;
    let e = &settings.editor;
    let on_off = |b: bool| if b { "on" } else { "off" }.to_owned();
    let val = match key.to_ascii_lowercase().as_str() {
        "format" => {
            if r.agent_table {
                "agent-markdown".to_owned()
            } else {
                r.format.name().to_owned()
            }
        }
        "expanded" => r.expanded.name().to_owned(),
        "max_rows" => {
            if r.max_rows == 0 {
                "unlimited".to_owned()
            } else {
                r.max_rows.to_string()
            }
        }
        "max_width" => {
            if r.max_width == 0 {
                "auto".to_owned()
            } else {
                r.max_width.to_string()
            }
        }
        "max_col_width" => r
            .max_col_width
            .map_or_else(|| "auto".to_owned(), |n| n.to_string()),
        "null_value" => r.human_null().to_owned(),
        "headers" => on_off(r.headers),
        "show_types" => on_off(r.show_types),
        "float_digits" => r
            .float_digits
            .map_or_else(|| "auto".to_owned(), |n| n.to_string()),
        "pager" => r.pager.name().to_owned(),
        "timing" => on_off(settings.timer),
        "echo" => on_off(settings.echo),
        "color" => on_off(e.color),
        "edit_mode" => e.edit_mode.name().to_owned(),
        "completion" => e.completion.name().to_owned(),
        "history_hints" => on_off(e.hints),
        "history_size" => e.history_size.to_string(),
        "history_file" => e
            .history_file
            .as_ref()
            .map_or_else(|| "(none)".to_owned(), |p| p.display().to_string()),
        _ => return None,
    };
    Some(val)
}

/// Formats all unified REPL settings in registry order.
pub fn format_all_settings(settings: &ReplSettings) -> String {
    let mut out = String::new();
    for spec in SETTINGS {
        if let Some(val) = format_setting(settings, spec.key) {
            writeln!(out, "{} = {val}", spec.key).expect("write to String");
        }
    }
    out
}

/// Outcome of mutating one setting via `.set <key> <value>`.
pub(crate) enum SettingMutation {
    Applied,
    HistorySize(usize),
    HistoryFile(PathBuf),
}

/// Applies a single typed setting mutation directly to `settings`.
pub(crate) fn apply_setting(
    settings: &mut ReplSettings,
    key: &str,
    raw_value: &str,
    color_supported: bool,
) -> exn::Result<SettingMutation, CliError> {
    let value = unquote(raw_value.trim());
    match key.trim().to_ascii_lowercase().as_str() {
        "format" => {
            settings.render.format = OutputFormat::parse(value)?;
            settings.render.agent_table = false;
        }
        "expanded" => {
            settings.render.expanded = ExpandedMode::parse(value)?;
        }
        "max_rows" => {
            settings.render.max_rows = parse_limit(value, &["off", "unlimited"])?;
        }
        "max_width" => {
            settings.render.max_width = parse_limit(value, &["auto"])?;
        }
        "max_col_width" => {
            let cap = parse_limit(value, &["auto", "off", "unlimited"])?;
            settings.render.max_col_width = (cap > 0).then_some(cap);
        }
        "null_value" => {
            settings.render.null_value = if value.eq_ignore_ascii_case("default") {
                None
            } else {
                Some(value.to_owned())
            };
        }
        "headers" => {
            settings.render.headers = parse_bool(value)?;
        }
        "show_types" => {
            settings.render.show_types = parse_bool(value)?;
        }
        "float_digits" => {
            if value.eq_ignore_ascii_case("auto") || value.eq_ignore_ascii_case("off") {
                settings.render.float_digits = None;
            } else {
                let d: usize = value.parse().map_err(|_| {
                    CliError::invalid_arg("float_digits expects auto or an integer 0..=15")
                })?;
                if d > 15 {
                    exn::bail!(CliError::invalid_arg(
                        "float_digits must be between 0 and 15"
                    ));
                }
                settings.render.float_digits = Some(d);
            }
        }
        "pager" => {
            settings.render.pager = PagerMode::parse(value)?;
        }
        "timing" => {
            settings.timer = parse_bool(value)?;
        }
        "echo" => {
            settings.echo = parse_bool(value)?;
        }
        "color" => {
            let enabled = parse_bool(value)? && color_supported;
            settings.editor.color = enabled;
            settings.render.color = enabled;
        }
        "edit_mode" => {
            settings.editor.edit_mode = EditMode::parse(value)?;
        }
        "completion" => {
            settings.editor.completion = CompletionStyle::parse(value)?;
        }
        "history_hints" => {
            settings.editor.hints = parse_bool(value)?;
        }
        "history_size" => {
            let size = parse_limit(value, &[])?;
            settings.editor.history_size = size;
            return Ok(SettingMutation::HistorySize(size));
        }
        "history_file" => {
            if !settings.render.terminal || value.is_empty() {
                exn::bail!(CliError::invalid_arg(
                    "history_file requires an interactive terminal and a path"
                ));
            }
            let path = std::path::absolute(expand_path(value))
                .map_err(|err| CliError::invalid_arg(format!("Invalid history path: {err}")))?;
            return Ok(SettingMutation::HistoryFile(path));
        }
        other => {
            exn::bail!(CliError::invalid_arg(format!(
                "Unknown REPL setting '{other}'. Run `.set` to list available settings."
            )));
        }
    }
    Ok(SettingMutation::Applied)
}

pub(crate) fn parse_bool(value: &str) -> exn::Result<bool, CliError> {
    if ["on", "true", "1"]
        .iter()
        .any(|v| value.eq_ignore_ascii_case(v))
    {
        Ok(true)
    } else if ["off", "false", "0"]
        .iter()
        .any(|v| value.eq_ignore_ascii_case(v))
    {
        Ok(false)
    } else {
        Err(CliError::invalid_arg(format!("Expected on or off, found '{value}'")).into())
    }
}

pub(crate) fn parse_limit(value: &str, zero_words: &[&str]) -> exn::Result<usize, CliError> {
    if zero_words
        .iter()
        .any(|word| value.eq_ignore_ascii_case(word))
    {
        return Ok(0);
    }
    value.parse().map_err(|_| {
        CliError::invalid_arg(format!("Expected a non-negative integer, found '{value}'")).into()
    })
}

pub(crate) fn unquote(value: &str) -> &str {
    for quote in ['\'', '"'] {
        if let Some(inner) = value
            .strip_prefix(quote)
            .and_then(|v| v.strip_suffix(quote))
        {
            return inner;
        }
    }
    value
}

pub(crate) fn expand_path(value: &str) -> PathBuf {
    let inner = unquote(value);
    let quote = (inner.len() != value.len()).then(|| value.chars().next().unwrap());
    resolve_path(&unescape_path(inner, quote))
}

pub(super) fn unescape_path(value: &str, quote: Option<char>) -> std::borrow::Cow<'_, str> {
    match quote {
        Some(quote) if value.contains(quote) => {
            std::borrow::Cow::Owned(value.replace(&format!("{quote}{quote}"), &quote.to_string()))
        }
        _ => std::borrow::Cow::Borrowed(value),
    }
}

pub(super) fn resolve_path(value: &str) -> PathBuf {
    if let Some(home) = goose_ir::GlobalContext::current().home_dir() {
        if value == "~" {
            return home;
        }
        if let Some(relative) = value.strip_prefix("~/") {
            return home.join(relative);
        }
    }
    PathBuf::from(value)
}

fn single_quoted_path_literal(value: &str) -> Option<String> {
    let trimmed = value.trim();
    let inner = trimmed.strip_prefix('\'')?.strip_suffix('\'')?;
    if inner.is_empty() {
        return None;
    }
    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            chars.next_if_eq(&'\'')?;
        }
    }
    Some(trimmed.to_owned())
}

fn is_local_data_file(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.contains(['"', '\'']) {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    let has_data_ext = [
        ".parquet", ".csv", ".tsv", ".json", ".jsonl", ".ndjson", ".goose",
    ]
    .iter()
    .any(|ext| lower.ends_with(ext));
    has_data_ext && std::path::Path::new(trimmed).is_file()
}

/// Formats a `.use <catalog[.namespace]>` target for SQL `USE`, folding unquoted ASCII
/// identifiers to lowercase while preserving explicit double-quoted identifiers.
pub(crate) fn format_use_target(value: &str) -> exn::Result<String, CliError> {
    let invalid = || {
        CliError::invalid_arg(
            "Expected a catalog or catalog.namespace target with nonempty segments",
        )
    };
    let mut parts: Vec<(String, bool)> = Vec::new();
    let mut part = String::new();
    let mut quoted = false;
    let mut was_quoted = false;
    let mut chars = value.trim().chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' if quoted && chars.next_if_eq(&'"').is_some() => part.push('"'),
            '"' => {
                quoted = !quoted;
                was_quoted = true;
            }
            '.' if !quoted => {
                let seg = if was_quoted {
                    std::mem::take(&mut part)
                } else {
                    std::mem::take(&mut part).trim().to_ascii_lowercase()
                };
                if seg.is_empty() {
                    return Err(invalid().into());
                }
                parts.push((seg, std::mem::take(&mut was_quoted)));
            }
            ch => part.push(ch),
        }
    }
    let last = if was_quoted {
        part
    } else {
        part.trim().to_ascii_lowercase()
    };
    if quoted || last.is_empty() {
        return Err(invalid().into());
    }
    parts.push((last, was_quoted));
    if parts.len() > 2 {
        return Err(invalid().into());
    }
    let is_simple_ident = |s: &str| {
        let mut bytes = s.bytes();
        bytes
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
            && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    };
    Ok(parts
        .into_iter()
        .map(|(seg, explicit_quote)| {
            if !explicit_quote && is_simple_ident(&seg) {
                seg
            } else {
                format!("\"{}\"", seg.replace('"', "\"\""))
            }
        })
        .collect::<Vec<_>>()
        .join("."))
}

/// Quotes a table or catalog.namespace.table identifier (or preserves a quoted file path).
pub(crate) fn quote_table(value: &str) -> exn::Result<String, CliError> {
    if let Some(literal) = single_quoted_path_literal(value) {
        return Ok(literal);
    }
    if is_local_data_file(value) {
        let escaped = value.trim().replace('\'', "''");
        return Ok(format!("'{escaped}'"));
    }
    let invalid =
        || CliError::invalid_arg("Expected a table name with nonempty identifier segments");
    let mut parts = Vec::new();
    let mut part = String::new();
    let mut quoted = false;
    let mut chars = value.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '"' if quoted && chars.next_if_eq(&'"').is_some() => part.push('"'),
            '"' => quoted = !quoted,
            '.' if !quoted => {
                if part.trim().is_empty() {
                    return Err(invalid().into());
                }
                parts.push(std::mem::take(&mut part));
            }
            ch => part.push(ch),
        }
    }
    if quoted || part.trim().is_empty() {
        return Err(invalid().into());
    }
    parts.push(part);
    Ok(parts
        .into_iter()
        .map(|part| format!("\"{}\"", part.trim().replace('"', "\"\"")))
        .collect::<Vec<_>>()
        .join("."))
}

/// Wildcard table filter matching (`*`, `%`, `?`, `_`).
pub fn table_matches(table: &str, pattern: &str) -> bool {
    let pattern = pattern.to_lowercase();
    let table = table.to_lowercase();
    if !pattern.contains(['*', '%', '?']) {
        return table.contains(&pattern);
    }
    let sql_wildcard = pattern.contains('%');
    let table: Vec<char> = table.chars().collect();
    let mut matches = vec![false; table.len() + 1];
    matches[0] = true;
    for ch in pattern.chars() {
        if matches!(ch, '*' | '%') {
            for i in 1..matches.len() {
                matches[i] |= matches[i - 1];
            }
        } else {
            for i in (1..matches.len()).rev() {
                matches[i] = matches[i - 1]
                    && (ch == '?' || (sql_wildcard && ch == '_') || ch == table[i - 1]);
            }
            matches[0] = false;
        }
    }
    matches[table.len()]
}

fn edit_distance(a: &str, b: &str) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    let mut curr = vec![0usize; b.len() + 1];
    for (i, &ca) in a.iter().enumerate() {
        curr[0] = i + 1;
        for (j, &cb) in b.iter().enumerate() {
            let cost = usize::from(ca != cb);
            curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
        }
        std::mem::swap(&mut prev, &mut curr);
    }
    prev[b.len()]
}
