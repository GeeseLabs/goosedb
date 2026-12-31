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

use crate::cli::Command;
use crate::cli::ConfigFiles;
use crate::cli::ConnectionArgs;
use crate::cli::ExecutionArgs;
use crate::cli::FlockCommand;
use crate::cli::JobCommand;
use crate::cli::ObjectCacheArgs;
use crate::cli::OutputFormat;
use crate::cli::TableJsonFormat;
use crate::cli::WorkerCommand;
use crate::cli::WorkerDrainArgs;
use crate::cli::WorkerListArgs;
use crate::cli::WorkerUndrainArgs;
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

/// Supported file/stream formats for `goose copy <src> <dst>`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "lowercase")]
pub enum CopyFormat {
    Csv,
    Tsv,
    Json,
    #[value(alias = "ndjson")]
    Jsonl,
    Parquet,
    Goose,
}

impl CopyFormat {
    pub(crate) fn from_format_name(name: &str) -> Option<Self> {
        match name {
            "csv" => Some(Self::Csv),
            "tsv" => Some(Self::Tsv),
            "json" => Some(Self::Json),
            "jsonl" => Some(Self::Jsonl),
            "parquet" => Some(Self::Parquet),
            "goose" => Some(Self::Goose),
            _ => None,
        }
    }

    pub(crate) fn text_format(self) -> Option<goose_io::TextFormat> {
        match self {
            Self::Csv => Some(goose_io::TextFormat::Csv),
            Self::Tsv => Some(goose_io::TextFormat::Tsv),
            Self::Json | Self::Jsonl => Some(goose_io::TextFormat::Jsonl),
            Self::Parquet | Self::Goose => None,
        }
    }

    pub fn from_location(location: &str) -> Option<Self> {
        Self::from_format_name(crate::dataset::format_name(location)?)
    }

    pub fn from_destination(location: &str) -> Option<Self> {
        Self::from_format_name(crate::dataset::output_format_name(location)?)
    }

    pub fn is_binary(self) -> bool {
        matches!(self, Self::Parquet | Self::Goose)
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Tsv => "tsv",
            Self::Json => "json",
            Self::Jsonl => "jsonl",
            Self::Parquet => "parquet",
            Self::Goose => "goose",
        }
    }

    pub(crate) fn reader_fn(self) -> &'static str {
        match self {
            Self::Csv => "read_csv",
            Self::Tsv => "read_tsv",
            Self::Json | Self::Jsonl => "read_jsonl",
            Self::Parquet => "read_parquet",
            Self::Goose => "read_goose",
        }
    }

    pub(crate) fn from_reader_fn(function: &str) -> Option<Self> {
        [
            Self::Csv,
            Self::Tsv,
            Self::Jsonl,
            Self::Parquet,
            Self::Goose,
        ]
        .into_iter()
        .find(|format| format.reader_fn() == function)
    }

    pub(crate) fn to_input_format(self) -> InputFormatArg {
        match self {
            Self::Csv => InputFormatArg::Csv,
            Self::Tsv => InputFormatArg::Tsv,
            Self::Json => InputFormatArg::Json,
            Self::Jsonl => InputFormatArg::Jsonl,
            Self::Parquet => InputFormatArg::Parquet,
            Self::Goose => InputFormatArg::Goose,
        }
    }

    pub(crate) fn from_stdin_format(fmt: crate::stdin_sniff::StdinDataFormat) -> Self {
        match fmt {
            crate::stdin_sniff::StdinDataFormat::Csv => Self::Csv,
            crate::stdin_sniff::StdinDataFormat::Tsv => Self::Tsv,
            crate::stdin_sniff::StdinDataFormat::Jsonl => Self::Jsonl,
            crate::stdin_sniff::StdinDataFormat::Parquet => Self::Parquet,
            crate::stdin_sniff::StdinDataFormat::Goose => Self::Goose,
        }
    }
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

    /// Use a local warehouse directory, `:memory:`, or remote catalog URI (env: GOOSE_CATALOG)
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
    /// Output format: table (box on TTY, ASCII otherwise), markdown, csv, tsv, json, or jsonl
    #[arg(help_heading = "Execution & Output", long, value_enum)]
    pub format: Option<OutputFormat>,
    /// Display each row as a vertical key/value card (expanded view)
    #[arg(help_heading = "Execution & Output", short = 'x', long)]
    pub expanded: bool,
    /// Render plain ASCII borders instead of Unicode box borders for `--format table`
    #[arg(help_heading = "Execution & Output", long)]
    pub ascii: bool,
    /// Omit column headers in tabular/delimited output (table, markdown, csv, tsv)
    #[arg(
        help_heading = "Execution & Output",
        long,
        visible_alias = "no-headers"
    )]
    pub no_header: bool,
    /// Enable agent mode: defaults output to compact typed-header Markdown, emits structured JSON
    /// errors and stderr cost summary, and composes with explicit --format (env: GOOSE_AGENT_MODE)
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
fn detect_agent_env(ctx: &goose_ir::GlobalContext) -> Option<&'static str> {
    AGENT_ENV_VARS.iter().copied().find(|&key| {
        ctx.non_empty_env(key)
            .is_some_and(|value| !is_falsy_env(&value))
    })
}

/// Resolves whether agent mode is enabled and describes the winning configuration source.
pub(crate) fn resolve_agent_mode(
    ctx: &goose_ir::GlobalContext,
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
        ctx,
        "GOOSE_AGENT_MODE",
        true,
        "GOOSE_AGENT_MODE expects true, false, 1 or 0",
    )? {
        return Ok((enabled, "environment".to_owned()));
    }
    if !interactive && let Some(var) = detect_agent_env(ctx) {
        return Ok((true, format!("environment ({var})")));
    }
    Ok((false, "default".to_owned()))
}

/// Whether an enabled agent mode was requested explicitly (`--agent` or `GOOSE_AGENT_MODE`)
/// rather than inferred from a coding-agent environment variable.
pub(crate) fn agent_mode_is_explicit(enabled: bool, source: &str) -> bool {
    enabled && !source.starts_with("environment (")
}

/// Decides whether errors use the single-line JSON envelope.
///
/// `--log-format json`, a JSON output format (`--format json`, `GOOSE_FORMAT=json` or
/// `[client].format = "json"`) and an explicit agent mode (`--agent` or `GOOSE_AGENT_MODE`)
/// select JSON; all other invocations render human errors on stderr even when non-TTY or
/// when ambient coding-agent environment variables are present.
pub(crate) fn decide_json_errors(
    explicit_agent: bool,
    configured_format: Option<OutputFormat>,
    log_json: bool,
) -> bool {
    log_json || explicit_agent || matches!(configured_format, Some(OutputFormat::Json))
}

/// Resolves the configured output format without defaults: `--format`, then `GOOSE_FORMAT`,
/// then `[client].format` in goose.toml. Unreadable configuration counts as unset.
fn configured_output_format(
    ctx: &goose_ir::GlobalContext,
    opts: &SqlOptions,
) -> Option<OutputFormat> {
    opts.format
        .or_else(|| {
            crate::config::non_empty_env_in(ctx, "GOOSE_FORMAT")
                .and_then(|f| OutputFormat::parse(&f).ok())
        })
        .or_else(|| {
            crate::config::layers::Settings::load_in(ctx, &opts.remote.files, false)
                .ok()?
                .file
                .client
                .format
        })
}

/// Best-effort check for whether top-level error reporting should emit structured JSON.
pub(crate) fn json_error_mode(
    ctx: &goose_ir::GlobalContext,
    command: &Command,
    log_json: bool,
) -> bool {
    use std::io::IsTerminal;

    let explicit_env_agent = crate::config::parse_bool_env(
        ctx,
        "GOOSE_AGENT_MODE",
        true,
        "GOOSE_AGENT_MODE expects true, false, 1 or 0",
    )
    .ok()
    .flatten()
    .unwrap_or(false);

    match command {
        Command::Sql(args) => {
            let has_script = args.command.is_some() || args.sql.is_some() || args.file.is_some();
            let interactive =
                !has_script && std::io::stdin().is_terminal() && std::io::stdout().is_terminal();
            let (agent_mode, source) =
                resolve_agent_mode(ctx, args.options.agent, args.options.no_agent, interactive)
                    .unwrap_or((args.options.agent, "command line".to_owned()));
            decide_json_errors(
                agent_mode_is_explicit(agent_mode, &source),
                configured_output_format(ctx, &args.options),
                log_json,
            )
        }
        Command::Inspect(args) => log_json || args.agent || explicit_env_agent,
        Command::Diff(args) => log_json || args.agent || explicit_env_agent,
        Command::Job(args) => {
            log_json
                || args.agent
                || (explicit_env_agent && !args.no_agent)
                || matches!(
                    &args.operation,
                    JobCommand::Ls {
                        format: Some(TableJsonFormat::Json),
                    } | JobCommand::Show {
                        format: Some(TableJsonFormat::Json),
                        ..
                    } | JobCommand::Result {
                        format: Some(OutputFormat::Json),
                        ..
                    }
                )
        }
        Command::Flock(cmd) => {
            log_json
                || explicit_env_agent
                || matches!(
                    cmd,
                    FlockCommand::Profiles {
                        format: Some(TableJsonFormat::Json),
                        ..
                    } | FlockCommand::Up {
                        format: Some(TableJsonFormat::Json),
                        ..
                    } | FlockCommand::Ls {
                        format: Some(TableJsonFormat::Json),
                    } | FlockCommand::Status {
                        format: Some(TableJsonFormat::Json),
                        ..
                    } | FlockCommand::Down {
                        format: Some(TableJsonFormat::Json),
                        ..
                    }
                )
        }
        Command::Worker(w) => {
            log_json
                || explicit_env_agent
                || matches!(
                    &w.command,
                    Some(
                        WorkerCommand::List(WorkerListArgs {
                            format: TableJsonFormat::Json,
                            ..
                        }) | WorkerCommand::Drain(WorkerDrainArgs {
                            format: TableJsonFormat::Json,
                            ..
                        }) | WorkerCommand::Undrain(WorkerUndrainArgs {
                            format: TableJsonFormat::Json,
                            ..
                        })
                    )
                )
        }
        _ => log_json || explicit_env_agent,
    }
}

#[derive(Args)]
#[command(after_help = r#"Examples:
  goose copy sales.csv sales.parquet --compression zstd --overwrite
  goose copy events.jsonl report.tsv --where "status = 'ok'" --limit 500
  cat raw.csv | goose copy - - --to-format jsonl
  goose copy sales.csv lake.analytics.sales -w Goosefile.toml --overwrite
  goose copy - lake.ns.events --connect http://127.0.0.1:8080 --append
  goose copy lake.ns.events export.parquet --connect http://127.0.0.1:8080
  goose copy sales.csv sales.parquet --show-sql"#)]
pub struct CopyArgs {
    /// Source file path, remote URI, table/relation, or `-` for stdin
    #[arg(value_name = "SRC")]
    pub source: String,
    /// Destination file path, remote URI, table name, or `-` for stdout
    #[arg(value_name = "DST")]
    pub target: String,
    #[command(flatten)]
    pub remote: ConnectionArgs,
    /// Local warehouse directory or remote catalog URI for local table targets (env:
    /// GOOSE_CATALOG)
    #[arg(
        help_heading = "Workspace & Data",
        long,
        conflicts_with = "connect",
        value_name = "NAME_OR_PATH"
    )]
    pub catalog: Option<String>,
    /// Choose a Goosefile for workspace relations, local tables, or remote URI auth
    #[arg(short = 'w', long, value_name = "FILE")]
    pub workspace: Option<String>,
    /// Disable automatic Goosefile discovery
    #[arg(long)]
    pub no_workspace: bool,
    /// Select a named workspace profile overlay (env: GOOSE_PROFILE)
    #[arg(long, value_name = "NAME")]
    pub profile: Option<String>,
    /// Writer identity for table mutations: adhoc (default), override, or managed:<owner>
    #[arg(
        long,
        value_name = "ORIGIN",
        value_parser = WriteOriginArg::parse,
        help_heading = "Connection"
    )]
    pub write_origin: Option<WriteOriginArg>,
    /// Idempotency key for one remote copy job; requires --connect (-C)
    #[arg(long, value_name = "KEY", help_heading = "Connection")]
    pub idempotency_key: Option<String>,
    /// Explicit source format (defaults to file extension or stdin auto-detection)
    #[arg(long = "from-format", value_enum, value_name = "FMT")]
    pub from_format: Option<CopyFormat>,
    /// Explicit destination format (defaults to destination extension; required for stdout `-`)
    #[arg(long = "to-format", value_enum, value_name = "FMT")]
    pub to_format: Option<CopyFormat>,
    /// Overwrite an existing destination file or replace an existing table
    #[arg(long, conflicts_with = "append")]
    pub overwrite: bool,
    /// Append rows by name into an existing destination table
    #[arg(long)]
    pub append: bool,
    /// Compression codec for Parquet/Goose output (e.g. zstd, snappy, lz4, uncompressed)
    #[arg(long, value_name = "CODEC")]
    pub compression: Option<String>,
    /// Single ASCII character field delimiter for CSV input/output (e.g. `;` or `|`)
    #[arg(long, value_name = "CHAR")]
    pub delimiter: Option<String>,
    /// Treat delimited input as headerless and omit headers on CSV/TSV output
    #[arg(long)]
    pub no_header: bool,
    /// Optional SQL WHERE predicate to filter rows before writing
    #[arg(long = "where", value_name = "EXPR")]
    pub filter: Option<String>,
    /// Maximum number of rows to copy
    #[arg(long, value_name = "N")]
    pub limit: Option<u64>,
    /// Print the runnable GooseDB SQL and exit without executing
    #[arg(long)]
    pub show_sql: bool,
    /// Allow writing raw binary formats (Parquet/Goose) directly to a terminal
    #[arg(long)]
    pub force: bool,
}

/// Writer identity sent with remote job submissions (`--write-origin`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOriginArg {
    Adhoc,
    Override,
    Managed(String),
}

impl WriteOriginArg {
    pub fn parse(raw: &str) -> Result<Self, String> {
        let trimmed = raw.trim();
        match trimmed.to_ascii_lowercase().as_str() {
            "adhoc" => return Ok(Self::Adhoc),
            "override" => return Ok(Self::Override),
            _ => {}
        }
        match trimmed.split_once(':') {
            Some((kind, owner))
                if kind.eq_ignore_ascii_case("managed") && !owner.trim().is_empty() =>
            {
                Ok(Self::Managed(owner.trim().to_owned()))
            }
            _ => Err(format!(
                "invalid write origin '{raw}' (expected adhoc, override, or managed:<owner>)"
            )),
        }
    }

    /// JSON form accepted by the coordinator job API.
    pub fn to_json(&self) -> serde_json::Value {
        match self {
            Self::Adhoc => serde_json::json!("adhoc"),
            Self::Override => serde_json::json!("override"),
            Self::Managed(owner) => serde_json::json!({ "managed": owner }),
        }
    }

    /// Wire representation passed directly to local embedded sessions.
    pub fn to_wire(&self) -> goose_ir::WriteOriginWire {
        match self {
            Self::Adhoc => goose_ir::WriteOriginWire::Adhoc,
            Self::Override => goose_ir::WriteOriginWire::Override,
            Self::Managed(owner) => goose_ir::WriteOriginWire::Managed(owner.clone()),
        }
    }
}

#[derive(Args, Default)]
pub struct SqlArgs {
    /// Submit one SQL statement to the coordinator, print its job ID (or JSON with --format json),
    /// and exit.
    #[arg(long, conflicts_with_all=["explain", "perf", "perf_out", "timing"])]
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
    /// Writer identity for table mutations and maintenance: adhoc (default), override, or
    /// managed:<owner>.
    #[arg(
        long,
        value_name = "ORIGIN",
        value_parser = WriteOriginArg::parse,
        help_heading = "Connection"
    )]
    pub write_origin: Option<WriteOriginArg>,
    /// Idempotency key for one remote statement; a retry with the same key returns the original
    /// job instead of running the statement again. Requires --connect.
    #[arg(long, value_name = "KEY", help_heading = "Connection")]
    pub idempotency_key: Option<String>,
    #[arg(skip)]
    pub bare_invocation: bool,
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
    /// Print white-box operator execution performance profile to stderr
    #[arg(help_heading = "Execution & Output", long)]
    pub perf: bool,
    /// Export execution profile artifact to a .json, .gprof.jsonl, .html, or .svg file
    #[arg(
        help_heading = "Execution & Output",
        long = "perf-out",
        value_name = "PATH"
    )]
    pub perf_out: Option<PathBuf>,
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
    #[arg(long, value_name = "NAME", hide_short_help = true)]
    pub profile: Option<String>,
    /// Loopback TCP port on 127.0.0.1 (defaults to 8080, falling back to a free port)
    #[arg(long, value_name = "PORT")]
    pub port: Option<u16>,
    /// Do not automatically open the browser after startup
    #[arg(long)]
    pub no_open: bool,
    /// Start the local workbench in read-only mode (env: GOOSE_READ_ONLY)
    #[arg(long)]
    pub read_only: bool,
    /// Watch the workspace file for changes and automatically reload
    #[arg(long)]
    pub watch: bool,
    /// Maximum memory budget for query execution (configure in goose.toml [execution] or pass
    /// here)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub memory_limit: Option<ByteSize>,
    /// Execution threads for the local engine (configure in goose.toml [execution] or pass here)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "N",
        hide_short_help = true
    )]
    pub threads: Option<usize>,
    /// Optional local scratch directory for disk spill
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "DIR",
        hide_short_help = true
    )]
    pub scratch_dir: Option<PathBuf>,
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
