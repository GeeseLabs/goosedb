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

//! Shorthand CLI argument rewriting and positional catalog promotion.

use clap::Parser;

use super::Cli;
use super::Command;

const KNOWN_SUBCOMMANDS: &[&str] = &[
    "copy",
    "sql",
    "ui",
    "serve",
    "worker",
    "perf",
    "config",
    "job",
    "flock",
    "workspace",
    "inspect",
    "mcp",
];

const BOOLEAN_OPTIONS: &[&str] = &[
    "--no-config",
    "--agent",
    "--no-agent",
    "--no-header",
    "--no-headers",
    "--timing",
    "--no-timing",
    "--no-workspace",
    "--explain",
    "--perf",
    "--detach",
    "--allow-local-paths",
    "--read-only",
    "-v",
    "--verbose",
];

/// Single authoritative table of value-taking flags accepted both before an explicit subcommand
/// (in both `--flag VAL` and `--flag=VAL` forms) and inside `goose sql` catalog promotion.
const PRE_SUBCOMMAND_VALUE_OPTIONS: &[&str] = &[
    "-w",
    "--workspace",
    "--format",
    "--catalog",
    "--connect",
    "--url",
    "--token",
    "--token-file",
    "--config",
    "--input",
    "--param",
    "--coordinator-id",
    "--max-rows",
    "--profile",
    "--node-size",
    "--threads",
    "--memory-limit",
    "--scratch-dir",
    "--cache-dir",
    "--cache-disk",
    "--cache-memory",
    "--tag",
    "--log-level",
    "--log-format",
];

/// Additional value-taking options specific to `goose sql` (not rotated before subcommands because
/// `goose -c "..."` / `goose -f file.sql` always target `sql`).
const SQL_ONLY_VALUE_OPTIONS: &[&str] = &["-f", "--file", "-c", "--command"];

fn is_inline_pre_subcommand_option(arg: &str) -> bool {
    (arg.starts_with("-w") && arg.len() > 2)
        || arg
            .split_once('=')
            .is_some_and(|(key, _)| PRE_SUBCOMMAND_VALUE_OPTIONS.contains(&key))
}

fn is_sql_value_option(option: &str) -> bool {
    PRE_SUBCOMMAND_VALUE_OPTIONS.contains(&option) || SQL_ONLY_VALUE_OPTIONS.contains(&option)
}

/// Parses SQL shorthand and opens a positional Goose catalog.
pub fn parse_cli_from<I, T>(itr: I) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let mut raw: Vec<std::ffi::OsString> = itr.into_iter().map(Into::into).collect();
    if raw.len() == 1 {
        raw.push("sql".into());
    }
    let first = raw.get(1).and_then(|arg| arg.to_str()).unwrap_or_default();
    if first == "sql" {
        promote_sql_catalog(&mut raw);
        return Cli::try_parse_from(raw);
    }
    if KNOWN_SUBCOMMANDS.contains(&first)
        || matches!(first, "--help" | "-h" | "--version" | "-V" | "help")
        || is_bare_unknown_subcommand(first)
    {
        return Cli::try_parse_from(raw);
    }

    // Accept connection and mode flags before an explicit subcommand.
    let mut index = 1;
    while let Some(arg) = raw.get(index).and_then(|arg| arg.to_str()) {
        if BOOLEAN_OPTIONS.contains(&arg) || is_inline_pre_subcommand_option(arg) {
            index += 1;
        } else if PRE_SUBCOMMAND_VALUE_OPTIONS.contains(&arg) {
            index += 2;
        } else {
            break;
        }
    }
    if let Some(subcommand) = raw
        .get(index)
        .filter(|_| index > 1)
        .and_then(|arg| arg.to_str())
    {
        let command_len = match subcommand {
            "sql" | "serve" | "ui" | "perf" | "inspect" | "copy" | "mcp" => 1,
            "worker"
                if raw
                    .get(index + 1)
                    .and_then(|v| v.to_str())
                    .is_some_and(|v| matches!(v, "list" | "ls" | "drain" | "undrain")) =>
            {
                2
            }
            "worker" => 1,
            "job"
                if raw
                    .get(index + 1)
                    .and_then(|v| v.to_str())
                    .is_some_and(|v| {
                        matches!(
                            v,
                            "ls" | "show"
                                | "wait"
                                | "cancel"
                                | "result"
                                | "preview"
                                | "sql"
                                | "fetch"
                        )
                    }) =>
            {
                2
            }
            "job" => 1,
            "config"
                if raw
                    .get(index + 1)
                    .and_then(|v| v.to_str())
                    .is_some_and(|v| matches!(v, "show" | "export")) =>
            {
                2
            }
            "workspace"
                if raw
                    .get(index + 1)
                    .and_then(|v| v.to_str())
                    .is_some_and(|v| {
                        matches!(
                            v,
                            "init" | "check" | "save" | "plan" | "diff" | "schema" | "reload"
                        )
                    }) =>
            {
                2
            }
            "flock"
                if raw
                    .get(index + 1)
                    .and_then(|v| v.to_str())
                    .is_some_and(|v| matches!(v, "profiles" | "up" | "ls" | "status" | "down")) =>
            {
                2
            }
            _ => 0,
        };
        if command_len > 0 {
            raw[1..index + command_len].rotate_right(command_len);
            if raw[1] == "sql" {
                promote_sql_catalog(&mut raw);
            }
            return Cli::try_parse_from(raw);
        }
    }
    let shorthand_directory = raw.len() == 2 && std::path::Path::new(&raw[1]).is_dir();
    raw.insert(1, "sql".into());
    promote_sql_catalog(&mut raw);
    let mut cli = Cli::try_parse_from(raw)?;
    if let Command::Sql(args) = &mut cli.command {
        args.shorthand_directory = shorthand_directory;
    }
    Ok(cli)
}

fn promote_sql_catalog(args: &mut Vec<std::ffi::OsString>) {
    let mut first_positional = None;
    let mut end_of_options = None;
    let mut index = 2;
    while let Some(arg) = args.get(index) {
        let Some(arg) = arg.to_str() else {
            first_positional.get_or_insert(index);
            index += 1;
            continue;
        };
        if arg == "--" {
            end_of_options = Some(index);
            if index + 1 < args.len() {
                first_positional.get_or_insert(index + 1);
            }
            break;
        }
        let (option, inline_value) = arg
            .split_once('=')
            .map_or((arg, false), |(key, _)| (key, true));
        if option == "--catalog" {
            return;
        }
        if !arg.starts_with('-') || arg == "-" {
            first_positional.get_or_insert(index);
        } else if !inline_value && is_sql_value_option(option) {
            index += 1;
        }
        index += 1;
    }
    let Some(position) = first_positional else {
        return;
    };
    if !args[position].to_str().is_some_and(is_catalog_shorthand) {
        return;
    }
    if let Some(delimiter) = end_of_options.filter(|delimiter| *delimiter < position) {
        let catalog = args.remove(position);
        args.splice(delimiter..delimiter, ["--catalog".into(), catalog]);
    } else {
        args.insert(position, "--catalog".into());
    }
}

fn begins_with_sql_keyword(arg: &str) -> bool {
    let first = arg.split_ascii_whitespace().next().unwrap_or_default();
    [
        "SELECT",
        "WITH",
        "VALUES",
        "CALL",
        "CREATE",
        "DROP",
        "INSERT",
        "COPY",
        "DESCRIBE",
        "DESC",
        "EXPLAIN",
        "SHOW",
        "PIVOT",
        "UNPIVOT",
        "SUMMARIZE",
        "ATTACH",
        "DETACH",
        "USE",
        "SET",
        "OPTIMIZE",
    ]
    .iter()
    .any(|word| first.eq_ignore_ascii_case(word))
}

fn is_bare_unknown_subcommand(arg: &str) -> bool {
    !arg.is_empty()
        && !arg.starts_with('-')
        && !arg.starts_with("/*")
        && !arg.contains(char::is_whitespace)
        && !arg.contains([';', '(', ')', '/', '\\', '.', ':'])
        && !begins_with_sql_keyword(arg)
        && !std::path::Path::new(arg).exists()
}

fn is_catalog_shorthand(arg: &str) -> bool {
    if goose_sample::is_sample_uri(arg) {
        return !arg.chars().any(char::is_whitespace);
    }
    let path = std::path::Path::new(arg);
    if path.is_dir() {
        return true;
    }
    if path.is_file() {
        return true;
    }
    !begins_with_sql_keyword(arg)
        && !arg.starts_with('-')
        && !arg.starts_with("/*")
        && (goose_io::goose_db::is_goose_location(arg)
            || (goose_io::is_remote_uri(arg) && !arg.chars().any(char::is_whitespace)))
}
