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

use std::path::Path;
use std::path::PathBuf;

use clap::Parser;

use crate::cli::Cli;
use crate::cli::Command;
use crate::cli::ExploreTarget;
use crate::internal_sql::RelationSource;

const KNOWN_SUBCOMMANDS: &[&str] = &[
    "copy",
    "sql",
    "ui",
    "serve",
    "worker",
    "job",
    "flock",
    "workspace",
    "inspect",
    "diff",
    "completions",
    "mcp",
];

const BOOLEAN_OPTIONS: &[&str] = &[
    "--no-config",
    "--agent",
    "--no-agent",
    "--no-header",
    "--no-headers",
    "--expanded",
    "-x",
    "--ascii",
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
    "-C",
    "--connect",
    "--token",
    "--token-file",
    "--config",
    "--input",
    "--input-format",
    "--param",
    "--coordinator-id",
    "--max-rows",
    "--profile",
    "--perf-out",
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
    "--write-origin",
    "--idempotency-key",
];

/// Additional value-taking options specific to `goose sql` (not rotated before subcommands because
/// `goose -c "..."` / `goose -f file.sql` always target `sql`).
const SQL_ONLY_VALUE_OPTIONS: &[&str] = &["-f", "--file", "-c", "--command"];

fn is_inline_pre_subcommand_option(arg: &str) -> bool {
    (arg.starts_with("-w") && arg.len() > 2)
        || (arg.starts_with("-C") && arg.len() > 2)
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
    let bare_invocation = raw.len() == 1;
    if bare_invocation {
        raw.push("sql".into());
    }
    let first = raw.get(1).and_then(|arg| arg.to_str()).unwrap_or_default();
    if first == "sql" {
        let (explore_target, shorthand_file) = promote_sql_catalog(&mut raw);
        let mut cli = Cli::try_parse_from(raw)?;
        if let Command::Sql(args) = &mut cli.command {
            args.bare_invocation = bare_invocation;
            args.shorthand_directory = matches!(explore_target, Some(ExploreTarget::Dir(_)));
            args.shorthand_file = shorthand_file;
            args.explore_target = explore_target;
        }
        return Ok(cli);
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
            "sql" | "serve" | "ui" | "inspect" | "diff" | "completions" | "copy" | "mcp" => 1,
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
                            "ls" | "list" | "show" | "status" | "wait" | "cancel" | "result"
                        )
                    }) =>
            {
                2
            }
            "job" => 1,
            "workspace"
                if raw
                    .get(index + 1)
                    .and_then(|v| v.to_str())
                    .is_some_and(|v| matches!(v, "init" | "check" | "diff" | "reload")) =>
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
            let (explore_target, shorthand_file) = if raw[1] == "sql" {
                promote_sql_catalog(&mut raw)
            } else {
                (None, None)
            };
            let mut cli = Cli::try_parse_from(raw)?;
            if let Command::Sql(args) = &mut cli.command {
                args.shorthand_directory = matches!(explore_target, Some(ExploreTarget::Dir(_)));
                args.shorthand_file = shorthand_file;
                args.explore_target = explore_target;
            }
            return Ok(cli);
        }
        if is_bare_unknown_subcommand(subcommand) {
            return Cli::try_parse_from(raw);
        }
    }
    raw.insert(1, "sql".into());
    let (explore_target, shorthand_file) = promote_sql_catalog(&mut raw);
    let mut cli = Cli::try_parse_from(raw)?;
    if let Command::Sql(args) = &mut cli.command {
        args.shorthand_directory = matches!(explore_target, Some(ExploreTarget::Dir(_)));
        args.shorthand_file = shorthand_file;
        args.explore_target = explore_target;
    }
    Ok(cli)
}

fn promote_sql_catalog(
    args: &mut Vec<std::ffi::OsString>,
) -> (Option<ExploreTarget>, Option<PathBuf>) {
    let mut positionals = Vec::new();
    let mut end_of_options = None;
    let mut has_sql_input_flag = false;
    let mut index = 2;
    while let Some(arg) = args.get(index) {
        let Some(arg) = arg.to_str() else {
            positionals.push(index);
            index += 1;
            continue;
        };
        if arg == "--" {
            end_of_options = Some(index);
            for pos in (index + 1)..args.len() {
                positionals.push(pos);
            }
            break;
        }
        let (option, inline_value) = arg
            .split_once('=')
            .map_or((arg, false), |(key, _)| (key, true));
        if option == "--catalog" {
            return (None, None);
        }
        if matches!(option, "-c" | "--command" | "-f" | "--file")
            || arg.starts_with("-c")
            || arg.starts_with("-f")
        {
            has_sql_input_flag = true;
        }
        if !arg.starts_with('-') || arg == "-" {
            positionals.push(index);
        } else if !inline_value && is_sql_value_option(option) {
            index += 1;
        }
        index += 1;
    }
    let Some(&position) = positionals.first() else {
        return (None, None);
    };
    let bare_single_positional = !has_sql_input_flag && positionals.len() == 1;
    if bare_single_positional {
        let path = Path::new(&args[position]);
        let missing_non_goose_data_file = args[position]
            .to_str()
            .is_some_and(is_missing_local_data_file_arg);
        if (path.is_file() && is_explorable_data_file(path)) || missing_non_goose_data_file {
            let removed = args.remove(position);
            return (Some(ExploreTarget::File(PathBuf::from(removed))), None);
        }
    }
    let has_sql_target = !bare_single_positional;
    if !args[position].to_str().is_some_and(|arg| {
        is_catalog_shorthand(arg) || (has_sql_target && is_new_warehouse_path(arg))
    }) {
        return (None, None);
    }
    let path = Path::new(&args[position]);
    let explore_dir = if bare_single_positional && path.is_dir() {
        Some(ExploreTarget::Dir(path.to_path_buf()))
    } else {
        None
    };
    let shorthand_file =
        if !bare_single_positional && path.is_file() && is_explorable_data_file(path) {
            Some(path.to_path_buf())
        } else {
            None
        };
    if let Some(delimiter) = end_of_options.filter(|delimiter| *delimiter < position) {
        let catalog = args.remove(position);
        args.splice(delimiter..delimiter, ["--catalog".into(), catalog]);
    } else {
        args.insert(position, "--catalog".into());
    }
    (explore_dir, shorthand_file)
}

fn is_explorable_data_file(path: &Path) -> bool {
    crate::dataset::format_name(&path.to_string_lossy()).is_some()
}

fn is_missing_local_data_file_arg(arg: &str) -> bool {
    let path = Path::new(arg);
    !arg.is_empty()
        && !path.exists()
        && !begins_with_sql_keyword(arg)
        && !arg.starts_with(['-', '\'', '"', '('])
        && !arg.starts_with("/*")
        && !arg.contains(char::is_whitespace)
        && !arg.contains([';', '(', ')', '\'', '"', '='])
        && !goose_io::is_sample_uri(arg)
        && !goose_io::is_remote_uri(arg)
        && !goose_io::goose_db::is_goose_location(arg)
        && is_explorable_data_file(path)
}

fn begins_with_sql_keyword(arg: &str) -> bool {
    let first = arg.split_ascii_whitespace().next().unwrap_or_default();
    [
        "SELECT",
        "FROM",
        "WITH",
        "VALUES",
        "TABLE",
        "CALL",
        "CREATE",
        "ALTER",
        "DROP",
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "TRUNCATE",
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
        "BEGIN",
        "COMMIT",
        "ROLLBACK",
        "OPTIMIZE",
        "VACUUM",
        "ANALYZE",
        "REFRESH",
    ]
    .iter()
    .any(|word| first.eq_ignore_ascii_case(word))
}

fn is_new_warehouse_path(arg: &str) -> bool {
    !arg.is_empty()
        && !arg.starts_with('-')
        && !arg.starts_with("/*")
        && !arg.contains(char::is_whitespace)
        && !arg.contains([';', '(', ')', '\'', '"', '='])
        && !begins_with_sql_keyword(arg)
        && !goose_io::is_remote_uri(arg)
        && !goose_io::is_sample_uri(arg)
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
    if goose_io::is_sample_uri(arg) {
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

pub(crate) fn preview_row_limit(max_rows: Option<usize>, agent_mode: bool) -> Option<usize> {
    match max_rows {
        Some(0) => None,
        Some(n) => Some(n),
        None => Some(if agent_mode {
            crate::output::DEFAULT_AGENT_MAX_ROWS
        } else {
            40
        }),
    }
}

pub(crate) fn file_source_sql(path: &Path) -> RelationSource {
    crate::dataset::uri_sql(&path.to_string_lossy())
}

pub(crate) fn sanitized_file_stem(path: &Path) -> Option<String> {
    let name = path.file_name()?.to_str()?;
    let lower = name.to_ascii_lowercase();
    let stripped = if lower.ends_with(".gz") {
        &name[..name.len() - 3]
    } else if lower.ends_with(".zst") {
        &name[..name.len() - 4]
    } else {
        name
    };
    let stem = Path::new(stripped).file_stem()?.to_str()?;
    let mut out = String::with_capacity(stem.len());
    for ch in stem.chars() {
        if ch.is_ascii_alphanumeric() || ch == '_' {
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push('_');
        }
    }
    let trimmed = out.trim_matches('_');
    if trimmed.is_empty() {
        return None;
    }
    let normalized = if trimmed.as_bytes()[0].is_ascii_digit() {
        format!("t_{trimmed}")
    } else {
        trimmed.to_owned()
    };
    (normalized != "_").then_some(normalized)
}

pub(crate) fn bind_file_explore_views(
    spec: &mut goose_io::workspace::WorkspaceSpec,
    path: &Path,
    source_sql: &RelationSource,
) {
    let stem = sanitized_file_stem(path);
    for name in ["_"].into_iter().chain(stem.as_deref()) {
        if !crate::stdin_sniff::workspace_has_relation(spec, name) {
            source_sql.all().temp_view(name).bind(spec);
        }
    }
}

pub(crate) fn render_dir_inventory(
    scan: &crate::local_scan::LocalFilesResponse,
    mode: &crate::repl::ReplSettings,
) -> exn::Result<(), crate::error::CliError> {
    use std::io::IsTerminal as _;
    use std::io::Write as _;

    let schema = goose_ir::Schema::new(vec![
        goose_ir::Field::new("name", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("format", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("size_bytes", goose_ir::DataType::Int64, false),
    ]);
    let total_rows = scan.files.len();
    let batches = if scan.files.is_empty() {
        Vec::new()
    } else {
        let names: Vec<_> = scan
            .files
            .iter()
            .map(|f| goose_ir::ScalarValue::Utf8(f.rel_path.clone()))
            .collect();
        let formats: Vec<_> = scan
            .files
            .iter()
            .map(|f| goose_ir::ScalarValue::Utf8(f.kind.clone()))
            .collect();
        let sizes: Vec<_> = scan
            .files
            .iter()
            .map(|f| goose_ir::ScalarValue::Int64(f.size_bytes.min(i64::MAX as u64) as i64))
            .collect();
        let batch = goose_vector::RowVector::new(
            std::sync::Arc::new(schema.clone()),
            vec![
                goose_vector::Vector::from_scalars(&goose_ir::DataType::Utf8, &names)
                    .map_err(|e| crate::error::CliError::internal(e.to_string()))?,
                goose_vector::Vector::from_scalars(&goose_ir::DataType::Utf8, &formats)
                    .map_err(|e| crate::error::CliError::internal(e.to_string()))?,
                goose_vector::Vector::from_scalars(&goose_ir::DataType::Int64, &sizes)
                    .map_err(|e| crate::error::CliError::internal(e.to_string()))?,
            ],
        )
        .map_err(|e| crate::error::CliError::internal(e.to_string()))?;
        vec![batch]
    };
    let output = crate::output::QueryOutput {
        placement: crate::output::Placement::Local,
        query_id: goose_control::jobs::new_job_id(),
        wall_ms: 0.0,
        schema,
        batches,
        routing_mode: goose_control::RoutingMode::LocalScaleUp,
        total_rows,
        bytes_scanned: 0,
        io_bytes: None,
        pruned_files: 0,
        file_counts_incomplete: false,
        pruned_row_groups: 0,
        plans: String::new(),
        profile: None,
        sink_summary: None,
        explain_text: None,
    };
    let stdout = std::io::stdout();
    let options = crate::output::RenderOptions {
        terminal: stdout.is_terminal(),
        ..mode.render.clone()
    };
    let mut out = std::io::BufWriter::with_capacity(64 * 1024, stdout.lock());
    crate::output::render_sql_output(
        &output,
        &options,
        false,
        false,
        &mut out,
        &mut std::io::stderr().lock(),
    )
    .map_err(crate::error::CliError::from_output)?;
    out.flush().map_err(crate::error::CliError::from_output)?;
    Ok(())
}
