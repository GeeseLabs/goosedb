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

use crate::cli::OutputFormat;
use crate::error::CliError;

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
    const ALL: [Self; 5] = [
        Self::Catalog,
        Self::Workspace,
        Self::Execution,
        Self::Display,
        Self::Session,
    ];

    const fn heading(self) -> &'static str {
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
    Schemas,
    Use,
    Tables,
    Views,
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
    Echo,
    MaxRows,
    NullValue,
    Set,
    Settings,
    Config,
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

/// Single source of truth for all REPL meta-commands.
pub const COMMANDS: &[CommandSpec] = &[
    // Catalog & exploration
    cmd(
        CommandId::Catalogs,
        ".catalogs",
        &[".databases", "\\l"],
        CommandCategory::Catalog,
        ".catalogs",
        "List active catalogs (aliases `.databases`, \\l)",
        ArgCompleter::None,
    ),
    cmd(
        CommandId::Schemas,
        ".schemas",
        &["\\dn"],
        CommandCategory::Catalog,
        ".schemas [pattern]",
        "List schemas, optionally filtered without regard to case",
        ArgCompleter::Catalog,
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
        CommandId::Views,
        ".views",
        &["\\dv"],
        CommandCategory::Catalog,
        ".views [pattern]",
        "List views, optionally filtered without regard to case",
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
        &["\\c"],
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
        ".format",
        &[".mode"],
        CommandCategory::Display,
        ".format [format]",
        "Set or show the output format (`.set format`, alias `.mode`)",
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
        ".timing",
        &[".timer", "\\timing"],
        CommandCategory::Display,
        ".timing [on|off]",
        "Show or hide statement timing (`.set timing`, alias `.timer`)",
        ArgCompleter::Values(ON_OFF),
    ),
    cmd(
        CommandId::Echo,
        ".echo",
        &[],
        CommandCategory::Display,
        ".echo [on|off]",
        "Echo SQL statements before executing them (`.set echo`)",
        ArgCompleter::Values(ON_OFF),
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
        CommandId::Config,
        ".config",
        &[],
        CommandCategory::Session,
        ".config [show|export [--format toml|json] [path]]",
        "Show or export effective session configuration as redacted TOML/JSON",
        ArgCompleter::Values(&["show", "export"]),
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
        &["\\?", "\\h", "help"],
        CommandCategory::Session,
        ".help [cmd]",
        "Show command help",
        ArgCompleter::Command,
    ),
    cmd(
        CommandId::Quit,
        ".quit",
        &["\\q", ".q", ".exit", "exit", "quit"],
        CommandCategory::Session,
        ".quit",
        "Exit the session (.q, .exit, \\q, exit, quit)",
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
        "Output format (table, markdown, csv, tsv, json, jsonl)",
        &[],
    ),
    setting(
        "ascii",
        "Use plain ASCII borders instead of Unicode box borders for table output",
        ON_OFF,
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
pub(crate) fn setting_value_choices(key: &str) -> &'static [&'static str] {
    if key.eq_ignore_ascii_case("format") {
        return OutputFormat::names();
    }
    lookup_setting(key).map_or(&[], |spec| spec.value_choices)
}

/// Returns true when `key` has predefined completion choices.
pub(crate) fn setting_has_choices(key: &str) -> bool {
    !setting_value_choices(key).is_empty()
}

/// Resolves `command` (canonical or alias) to its canonical name, or returns the original token.
pub fn canonical(command: &str) -> &str {
    lookup_command(command).map_or(command, |spec| spec.name)
}

/// Returns the one-line summary for a command or alias.
pub(crate) fn description(name: &str) -> Option<&'static str> {
    lookup_command(name).map(|spec| spec.summary)
}

/// Iterates over every canonical command name and slash alias (for completion and help).
pub(crate) fn command_tokens() -> impl Iterator<Item = &'static str> {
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
pub(crate) fn is_meta(line: &str) -> bool {
    if line.contains(['\r', '\n']) {
        return false;
    }
    let value = trim_command(line);
    if value.starts_with(['.', '\\']) {
        return true;
    }
    lookup_command(value).is_some()
}

fn trim_command(line: &str) -> &str {
    let line = line.trim();
    line.strip_suffix(';').unwrap_or(line).trim_end()
}

/// Parses a meta-command line into `(canonical_command_name, trimmed_args)`.
pub(crate) fn parse(line: &str) -> (String, &str) {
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
            let dist = goose_control::edit_distance(&needle, candidate);
            if dist <= 2 && best.is_none_or(|(b, _)| dist < b) {
                best = Some((dist, spec.name));
            }
        }
    }
    best.map(|(_, name)| name)
}

/// Formats an "Unknown command" error with a typo suggestion when one is close.
pub(crate) fn unknown_command_error(command: &str) -> CliError {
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
        "\n.help <command> shows detailed usage for any command or shortcut.\n\
         ? <question> runs GOOSE_AI_CMD with schema-only JSON and loads SQL into the prompt (never auto-executes)."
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
