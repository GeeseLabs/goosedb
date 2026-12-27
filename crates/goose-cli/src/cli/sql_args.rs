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

//! Argument definitions for `sql`, `copy`, and `ui` commands plus agent-mode detection.

use std::path::PathBuf;

use clap::Args;
use clap::ValueEnum;

use super::Command;
use super::ConfigFiles;
use super::ConnectionArgs;
use super::ExecutionArgs;
use super::ObjectCacheArgs;
use super::OutputFormat;
use crate::config::ByteSize;
use crate::error::CliError;

/// Target opened directly via bare `goose <file>` or `goose <dir>` shorthand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ExploreTarget {
    File(PathBuf),
    Dir(PathBuf),
}

/// Explicit input format override for piped stdin (`--input-format`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "lowercase")]
pub enum InputFormatArg {
    Auto,
    Sql,
    Csv,
    Tsv,
    Json,
    #[value(alias = "ndjson")]
    Jsonl,
    Parquet,
    Goose,
}

#[derive(Args, Default)]
pub struct SqlOptions {
    #[command(flatten)]
    pub remote: ConnectionArgs,
    /// Read a declarative workspace from a file or URI (env: GOOSE_WORKSPACE).
    #[arg(
        help_heading = "Workspace & Data",
        short = 'w',
        long,
        value_name = "FILE"
    )]
    pub workspace: Option<String>,
    /// Disable automatic Goosefile discovery.
    #[arg(help_heading = "Workspace & Data", long)]
    pub no_workspace: bool,
    /// Select a named workspace profile overlay (env: GOOSE_PROFILE).
    #[arg(help_heading = "Workspace & Data", long, value_name = "NAME")]
    pub profile: Option<String>,

    /// Use a local .goose file, local directory, or remote catalog URI (env: GOOSE_CATALOG)
    #[arg(
        help_heading = "Workspace & Data",
        long,
        conflicts_with = "connect",
        value_name = "NAME_OR_PATH"
    )]
    pub catalog: Option<String>,

    #[command(flatten)]
    pub common: ExecutionArgs,
    #[command(flatten)]
    pub cache: ObjectCacheArgs,
    /// Output format (defaults to box in an interactive terminal and table otherwise)
    #[arg(help_heading = "Execution & Output", long, value_enum)]
    pub format: Option<OutputFormat>,
    /// Omit column headers in tabular output (table, box, markdown, csv, tsv, line)
    #[arg(
        help_heading = "Execution & Output",
        long,
        visible_alias = "no-headers"
    )]
    pub no_header: bool,
    /// Enable agent mode: compact typed-header Markdown, truncation footer, structured JSON
    /// errors, and stderr execution cost summary (env: GOOSE_AGENT_MODE)
    #[arg(help_heading = "Execution & Output", long, conflicts_with = "no_agent")]
    pub agent: bool,
    /// Disable agent mode even when coding-agent environment variables are set
    #[arg(help_heading = "Execution & Output", long, conflicts_with = "agent")]
    pub no_agent: bool,
    /// Maximum rows to display (0 for unlimited; defaults to 50 in agent mode, 40 in interactive
    /// REPL)
    #[arg(help_heading = "Execution & Output", long, value_name = "N")]
    pub max_rows: Option<usize>,
    /// Write one elapsed time per completed query to stderr.
    #[arg(long, help_heading = "Execution & Output")]
    pub timing: bool,
    /// Suppress elapsed time even when enabled in configuration.
    #[arg(long, conflicts_with = "timing", help_heading = "Execution & Output")]
    pub no_timing: bool,
}

/// Environment variables set by common coding agents that activate agent mode automatically
/// in non-interactive CLI invocations unless explicitly overridden.
const AGENT_ENV_VARS: &[&str] = &[
    "AI_AGENT",
    "CLAUDECODE",
    "CLAUDE_CODE",
    "CODEX_CI",
    "CODEX_SANDBOX",
    "CURSOR_AGENT",
    "ANTIGRAVITY_AGENT",
    "WINDSURF_AGENT",
    "OPENCODE",
    "AIDER",
];

fn is_falsy_env(value: &str) -> bool {
    matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "0" | "false" | "off" | "no"
    )
}

/// Returns the first active coding-agent environment variable name, if any.
fn detect_agent_env() -> Option<&'static str> {
    let ctx = goose_ir::GlobalContext::current();
    AGENT_ENV_VARS.iter().copied().find(|&key| {
        ctx.non_empty_env(key)
            .is_some_and(|value| !is_falsy_env(&value))
    })
}

/// Resolves whether agent mode is enabled and describes the winning configuration source.
pub(crate) fn resolve_agent_mode(
    agent: bool,
    no_agent: bool,
    interactive: bool,
) -> exn::Result<(bool, String), CliError> {
    if no_agent {
        return Ok((false, "command line".to_owned()));
    }
    if agent {
        return Ok((true, "command line".to_owned()));
    }
    if let Some(enabled) = crate::config::parse_bool_env(
        "GOOSE_AGENT_MODE",
        true,
        "GOOSE_AGENT_MODE expects true, false, 1 or 0",
    )? {
        return Ok((enabled, "environment".to_owned()));
    }
    if !interactive && let Some(var) = detect_agent_env() {
        return Ok((true, format!("environment ({var})")));
    }
    Ok((false, "default".to_owned()))
}

/// Best-effort check for whether top-level error reporting should emit structured JSON.
pub(crate) fn effective_agent_mode(command: &Command) -> bool {
    use std::io::IsTerminal;

    let Command::Sql(args) = command else {
        return false;
    };
    let has_script = args.command.is_some() || args.sql.is_some() || args.file.is_some();
    let interactive =
        !has_script && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
    resolve_agent_mode(args.options.agent, args.options.no_agent, interactive)
        .map(|(enabled, _)| enabled)
        .unwrap_or(args.options.agent)
}

#[derive(Args)]
pub struct CopyArgs {
    pub source: String,
    pub target: String,
    #[command(flatten)]
    pub remote: ConnectionArgs,
    #[arg(short = 'w', long)]
    pub workspace: Option<String>,
    /// Input format (default: filename extension, CSV for stdin)
    #[arg(long)]
    pub format: Option<String>,
    #[arg(long, conflicts_with = "append")]
    pub overwrite: bool,
    #[arg(long)]
    pub append: bool,
}

#[derive(Args, Default)]
pub struct SqlArgs {
    /// Submit one SQL statement to the coordinator, print its job ID (or JSON with --format json),
    /// and exit.
    #[arg(long, conflicts_with_all=["explain", "perf", "timing"])]
    pub detach: bool,
    /// Remember a detached job under this name for `@NAME`
    #[arg(long, requires = "detach", value_name = "NAME")]
    pub tag: Option<String>,
    /// Bind a local file, scratch ID or retained remote job as a table (repeatable)
    #[arg(
        long = "input",
        value_name = "ALIAS=FILE_OR_ID",
        help_heading = "Connection"
    )]
    pub inputs: Vec<String>,
    /// Bind a named scalar to $name throughout a SQL script (repeatable)
    #[arg(
        long = "param",
        value_name = "NAME=VALUE",
        help_heading = "Execution & Output"
    )]
    pub params: Vec<String>,
    /// Pin submitted remote queries (and `--input` bindings) to a specific coordinator ID
    #[arg(long, value_name = "ID", help_heading = "Connection")]
    pub coordinator_id: Option<String>,
    #[arg(skip)]
    pub shorthand_directory: bool,
    #[arg(skip)]
    pub shorthand_file: Option<PathBuf>,
    #[arg(skip)]
    pub explore_target: Option<ExploreTarget>,
    /// Input format for piped stdin (auto-detected by default)
    #[arg(
        long = "input-format",
        value_enum,
        value_name = "FMT",
        help_heading = "Workspace & Data"
    )]
    pub input_format: Option<InputFormatArg>,
    #[command(flatten)]
    pub options: SqlOptions,
    /// Print logical, optimized, and physical plans
    #[arg(help_heading = "Execution & Output", long)]
    pub explain: bool,
    /// Print white-box operator execution performance profile
    #[arg(help_heading = "Execution & Output", long)]
    pub perf: bool,
    /// Execute SQL non-interactively and exit
    #[arg(
        help_heading = "Execution & Output",
        short = 'c',
        long = "command",
        value_name = "SQL",
        conflicts_with = "sql",
        allow_hyphen_values = true
    )]
    pub command: Option<String>,
    /// Execute statements from a SQL script and exit
    #[arg(help_heading = "Execution & Output", short = 'f', long = "file", value_name = "PATH", conflicts_with_all = ["command", "sql"])]
    pub file: Option<PathBuf>,
    /// Positional SQL statement to execute non-interactively (alternative to -c/--command)
    #[arg(value_name = "SQL", conflicts_with = "command")]
    pub sql: Option<String>,
}

#[derive(Debug, Args)]
pub struct UiArgs {
    /// Local directory or data file to mount in the workbench (defaults to current directory)
    #[arg(value_name = "PATH", conflicts_with = "catalog")]
    pub path: Option<PathBuf>,
    /// Local warehouse directory, `:memory:`, or remote catalog URI to mount in the workbench
    #[arg(long = "catalog", value_name = "CATALOG", conflicts_with = "path")]
    pub catalog: Option<String>,
    /// Read a declarative workspace from a file or URI (env: GOOSE_WORKSPACE)
    #[arg(short = 'w', long, value_name = "FILE")]
    pub workspace: Option<String>,
    /// Select a named workspace profile overlay (env: GOOSE_PROFILE)
    #[arg(long, value_name = "NAME")]
    pub profile: Option<String>,
    /// Loopback TCP port on 127.0.0.1 (defaults to 8080, falling back to a free port)
    #[arg(long, value_name = "PORT")]
    pub port: Option<u16>,
    /// Do not automatically open the browser after startup
    #[arg(long)]
    pub no_open: bool,
    /// Maximum memory budget for query execution (e.g. 2GiB, 512MiB)
    #[arg(long, value_name = "SIZE")]
    pub memory_limit: Option<ByteSize>,
    /// Execution threads for the local engine
    #[arg(long, value_name = "N")]
    pub threads: Option<usize>,
    /// Optional local scratch directory for disk spill
    #[arg(long, value_name = "DIR")]
    pub scratch_dir: Option<PathBuf>,
    /// Start the local workbench in read-only mode (env: GOOSE_READ_ONLY)
    #[arg(long)]
    pub read_only: bool,
    /// Watch the workspace file for changes and automatically reload
    #[arg(long)]
    pub watch: bool,
    #[command(flatten)]
    pub files: ConfigFiles,
}

impl std::fmt::Debug for SqlOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlOptions").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for CopyArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CopyArgs").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for SqlArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlArgs").finish_non_exhaustive()
    }
}
