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

//! Single declarative registry for client-control REPL meta-commands.
//!
//! Only client operations that SQL itself cannot express live here; removed SQL-duplicate
//! dot-commands return a one-line pointer to the equivalent SQL statement.

use std::fmt::Write as _;

use crate::cli::OutputFormat;
use crate::error::CliError;

/// Logical grouping shown in `.help`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandCategory {
    Display,
    Io,
    Session,
}

impl CommandCategory {
    const ALL: [Self; 3] = [Self::Display, Self::Io, Self::Session];

    const fn heading(self) -> &'static str {
        match self {
            Self::Display => "Display",
            Self::Io => "I/O & Scripts",
            Self::Session => "Session",
        }
    }
}

/// Argument completion strategy declared directly on each [`CommandSpec`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArgCompleter {
    None,
    Command,
    Format,
    Path { allow_stdout: bool },
    Values(&'static [&'static str]),
}

/// Typed dispatch identifier for every canonical REPL meta-command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CommandId {
    Mode,
    Expanded,
    Output,
    Once,
    Read,
    Connect,
    Cd,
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

const EXPANDED_CHOICES: &[&str] = &["off", "on", "auto"];

/// Single source of truth for all client-control REPL meta-commands.
pub const COMMANDS: &[CommandSpec] = &[
    // Display
    cmd(
        CommandId::Mode,
        ".mode",
        &[".format"],
        CommandCategory::Display,
        ".mode [format]",
        "Set or show output format (table, markdown, csv, tsv, json, jsonl)",
        ArgCompleter::Format,
    ),
    cmd(
        CommandId::Expanded,
        ".expanded",
        &["\\x"],
        CommandCategory::Display,
        ".expanded [off|on|auto]",
        "Set or show expanded single-row cards (\\x toggles, \\G one-shot)",
        ArgCompleter::Values(EXPANDED_CHOICES),
    ),
    // I/O & scripts
    cmd(
        CommandId::Output,
        ".output",
        &[],
        CommandCategory::Io,
        ".output [path|stdout]",
        "Write query results to a file or back to stdout",
        ArgCompleter::Path { allow_stdout: true },
    ),
    cmd(
        CommandId::Once,
        ".once",
        &[],
        CommandCategory::Io,
        ".once <path>",
        "Write the next query result to a file",
        ArgCompleter::Path {
            allow_stdout: false,
        },
    )
    .required(),
    cmd(
        CommandId::Read,
        ".read",
        &["\\i"],
        CommandCategory::Io,
        ".read <path>",
        "Execute a SQL script file",
        ArgCompleter::Path {
            allow_stdout: false,
        },
    )
    .required(),
    cmd(
        CommandId::Cd,
        ".cd",
        &[],
        CommandCategory::Io,
        ".cd [path]",
        "Change the working directory",
        ArgCompleter::Path {
            allow_stdout: false,
        },
    ),
    // Session
    cmd(
        CommandId::Connect,
        ".connect",
        &["\\c"],
        CommandCategory::Session,
        ".connect [target|local] [--token <token>|--token-file <path>]",
        "Open a local database or connect to an HTTP coordinator / named connection",
        ArgCompleter::Values(&["local"]),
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

/// Returns a one-line SQL or CLI hint when `token` matches a removed legacy dot-command.
pub fn removed_command_hint(token: &str) -> Option<&'static str> {
    match token.trim().to_ascii_lowercase().as_str() {
        ".catalogs" | ".databases" | "\\l" => Some("use SQL: SHOW CATALOGS;"),
        ".schemas" | "\\dn" => Some("use SQL: SHOW SCHEMAS;"),
        ".use" => Some("use SQL: USE <catalog[.schema]>;"),
        ".tables" | "\\dt" => Some("use SQL: SHOW TABLES;"),
        ".views" | "\\dv" => Some("use SQL: SHOW VIEWS;"),
        ".schema" | "\\d" => Some("use SQL: DESCRIBE <table>; (or SHOW TABLES;)"),
        ".describe" => Some("use SQL: DESCRIBE <table>;"),
        ".summarize" => Some("use SQL: SUMMARIZE <table>;"),
        ".set" => Some("use SQL: SET <key> = <value>; (or .mode / .expanded for display)"),
        ".settings" => Some("use SQL: SHOW SETTINGS;"),
        ".explain" => Some("use SQL: EXPLAIN <query>;"),
        ".perf" => Some("use SQL: EXPLAIN ANALYZE <query>; (or pass --perf / --perf-out)"),
        ".workspace" => Some("use CLI: goose workspace {init,check} or SQL: ATTACH / DETACH / USE"),
        ".config" => Some("edit ~/.config/goose/goose.toml directly"),
        ".headers" => Some("pass --header or --no-header on the command line"),
        ".timing" | ".timer" | "\\timing" => Some("pass --timing on the command line"),
        ".echo" => Some("run SQL scripts with `goose -f <file>`"),
        ".maxrows" => Some("use SQL: LIMIT <n>; (or pass --max-rows)"),
        ".nullvalue" => Some("configure [client].null_value in goose.toml"),
        ".history" => Some("use Ctrl+R to search history or Up/Down in the REPL"),
        _ => None,
    }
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

/// Formats an error for an unrecognized or removed command with a direct hint when available.
pub(crate) fn unknown_command_error(command: &str) -> CliError {
    if let Some(hint) = removed_command_hint(command) {
        return CliError::invalid_arg(format!("Command '{command}' was removed — {hint}"));
    }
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
        "\nSQL Introspection (single-line runs on Enter without `;`)\n\
         \x20 SHOW CATALOGS;  SHOW SCHEMAS;  SHOW TABLES;  SHOW VIEWS;  SHOW SETTINGS;\n\
         \x20 DESCRIBE <table>;  SUMMARIZE <table>;  USE <catalog[.schema]>;  SET <key> = <value>;\n\
         \n.help <command> shows detailed usage for any command or shortcut."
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
