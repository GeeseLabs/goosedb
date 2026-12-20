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

//! REPL command parsing and help.

use std::path::PathBuf;

use crate::error::CliError;

const HELP: &[(&str, &str)] = &[
    (".help [command]", "Show command help"),
    (
        ".tables [pattern]",
        "List tables, optionally filtered without regard to case",
    ),
    (
        ".workspace [show|init [path]|load <file>|save [path]|reset]",
        "Inspect, load or save the workspace",
    ),
    (".databases", "List databases"),
    (
        ".schema [table]",
        "Show the schema of a table or list tables",
    ),
    (".describe <table>", "Describe a table"),
    (".summarize <table>", "Summarize a table"),
    (
        ".mode [format]",
        "Set or show the output format (.format is an alias)",
    ),
    (
        ".maxrows [number|off]",
        "Set or show the row limit for human-readable output",
    ),
    (
        ".width [columns|auto]",
        "Set or show the maximum display width (.maxwidth is an alias)",
    ),
    (
        ".maxcolwidth [columns|auto]",
        "Set or show the maximum width per column",
    ),
    (
        ".expanded [on|off|auto]",
        "Set or show expanded single-row card display (\\x toggles)",
    ),
    (
        ".types [on|off]",
        "Show or hide column type subtitles in box and expanded views",
    ),
    (
        ".pager [off|auto|on]",
        "Set or show terminal pager mode (GOOSE_PAGER / PAGER / less)",
    ),
    (
        ".nullvalue [text|default]",
        "Set or show the display text for NULL",
    ),
    (
        ".headers [on|off]",
        "Set or show column headers (.header is an alias)",
    ),
    (".timer [on|off]", "Set or show statement timing"),
    (
        ".perf [on|off|--export [--no-sql] FILE]",
        "Set or show operator performance profiles (.profile is an alias)",
    ),
    (".explain [on|off]", "Set or show query plans"),
    (".echo [on|off]", "Set or show SQL echo"),
    (
        ".output [path|stdout]",
        "Set or show the result destination",
    ),
    (".once <path>", "Write the next statement result to a file"),
    (
        ".connect <target> [--token <token> | --token-file <path>]",
        "Open a local database or connect to an HTTP coordinator",
    ),
    (".read <path>", "Execute a SQL file"),
    (
        ".history [number|clear]",
        "Show recent entries or clear history",
    ),
    (".cd [path]", "Change the working directory"),
    (".clear", "Clear the terminal screen"),
    (
        ".settings [key]",
        "Show SQL session values and their sources",
    ),
    (
        ".set [key value]",
        "Show or change a REPL setting for this session",
    ),
    (".quit", "Exit the session (.exit and .q are aliases)"),
];

const ALIASES: &[(&str, &str)] = &[
    ("\\?", ".help"),
    ("\\dt", ".tables"),
    ("\\d", ".schema"),
    ("\\l", ".databases"),
    ("\\i", ".read"),
    ("\\q", ".quit"),
    ("\\timing", ".timer"),
    ("\\x", ".expanded"),
];

pub(super) fn names() -> impl Iterator<Item = &'static str> {
    HELP.iter()
        .map(|(usage, _)| usage.split_whitespace().next().unwrap())
        .chain([".format", ".header", ".maxwidth", ".exit", ".q", ".profile"])
        .chain(ALIASES.iter().map(|(name, _)| *name))
}

pub(super) fn canonical(command: &str) -> &str {
    match command {
        "quit" | "exit" | ".exit" | ".q" => ".quit",
        "help" | "?" => ".help",
        "clear" => ".clear",
        ".format" => ".mode",
        ".header" => ".headers",
        ".maxwidth" => ".width",
        value => ALIASES
            .iter()
            .find(|(alias, _)| *alias == value)
            .map_or(value, |(_, name)| name),
    }
}

pub(super) fn suggest_dot(command: &str) -> Option<String> {
    let rest = command.strip_prefix('\\')?;
    if rest.is_empty() {
        return None;
    }
    let dotted = format!(".{rest}");
    names().any(|name| name == dotted).then_some(dotted)
}

pub(super) fn is_meta(line: &str) -> bool {
    if line.contains(['\r', '\n']) {
        return false;
    }
    let value = trim_command(line);
    value.starts_with(['.', '\\'])
        || ["quit", "exit", "help", "?", "clear"]
            .iter()
            .any(|command| value.eq_ignore_ascii_case(command))
}

pub(super) fn trim_command(line: &str) -> &str {
    let line = line.trim();
    line.strip_suffix(';').unwrap_or(line).trim_end()
}

pub(super) fn parse(line: &str) -> (String, &str) {
    let (command, args) = trim_command(line)
        .split_once(char::is_whitespace)
        .unwrap_or((trim_command(line), ""));
    (
        canonical(&command.to_ascii_lowercase()).to_owned(),
        args.trim(),
    )
}

pub fn help(value: &str) -> exn::Result<String, CliError> {
    if !value.is_empty() {
        let value = value.to_ascii_lowercase();
        let dotted = if value.starts_with(['.', '\\']) {
            value
        } else {
            format!(".{value}")
        };
        let name = canonical(&dotted);
        let (usage, text) = HELP
            .iter()
            .find(|(usage, _)| usage.split_whitespace().next() == Some(name))
            .ok_or_else(|| CliError::invalid_arg(format!("Unknown command '{name}'")))?;
        let mut detail = format!("{usage}\n  {text}\n");
        if name == ".mode" {
            detail.push_str("  Formats: ");
            detail.push_str(&crate::cli::OutputFormat::names().join(", "));
            detail.push('\n');
        }
        return Ok(detail);
    }
    let mut text = String::new();
    use std::fmt::Write as _;
    for (heading, range) in [
        ("Catalog", 1..7),
        ("Display", 7..20),
        ("Session", 20..HELP.len()),
    ] {
        writeln!(text, "{heading}").expect("write to String");
        for &(usage, description) in &HELP[range] {
            writeln!(text, "  {usage:<24} {description}").expect("write to String");
        }
    }
    text.push_str("\nBackslash aliases\n  \\? .help   \\dt .tables   \\d .schema   \\l .databases   \\i .read   \\q .quit   \\timing .timer   \\x .expanded\n  End a query with \\G to display that result in expanded card view.\n\n.help [command] shows help for one command.\n");
    text.push_str(concat!(
        "\nSamples\n",
        "  SELECT * FROM sample_datasets()\n",
        "  SELECT * FROM sample_queries('telemetry')\n",
        "  CALL tpch(6); SELECT * FROM sample.market.trades LIMIT 5;\n",
        "  CALL dbgen(sf = 0.01) materializes TPC-H tables in a writable warehouse or standalone session.\n",
    ));
    Ok(text)
}

pub(super) fn unquote(value: &str) -> &str {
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
