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

//! Command-line parser definitions and shared argument groups.

pub(crate) mod cluster_args;
pub(crate) mod sql_args;

use std::ffi::OsString;
use std::path::PathBuf;

use clap::Args;
use clap::CommandFactory as _;
use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use clap::error::ContextKind;
use clap::error::ContextValue;
use clap::error::ErrorKind;
use serde::Deserialize;
use serde::Serialize;

pub use self::cluster_args::FlockArgs;
pub use self::cluster_args::FlockCommand;
pub use self::cluster_args::JobArgs;
pub use self::cluster_args::JobCommand;
pub use self::cluster_args::ServeArgs;
pub use self::cluster_args::WorkerArgs;
pub use self::cluster_args::WorkerTransportArg;
pub use self::sql_args::InputFormatArg;
pub use self::sql_args::SqlArgs;
pub use self::sql_args::SqlOptions;
pub use self::sql_args::UiArgs;
pub use self::sql_args::WriteOriginArg;
pub(crate) use self::sql_args::decide_json_errors;
pub(crate) use self::sql_args::json_error_mode;
use crate::config::ByteSize;
use crate::error::CliError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevelArg {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl From<log::Level> for LogLevelArg {
    fn from(level: log::Level) -> Self {
        match level {
            log::Level::Error => Self::Error,
            log::Level::Warn => Self::Warn,
            log::Level::Info => Self::Info,
            log::Level::Debug => Self::Debug,
            log::Level::Trace => Self::Trace,
        }
    }
}

impl LogLevelArg {
    pub(crate) fn parse_env(raw: &str) -> exn::Result<Self, CliError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "error" => Ok(Self::Error),
            "warn" | "warning" => Ok(Self::Warn),
            "info" => Ok(Self::Info),
            "debug" => Ok(Self::Debug),
            "trace" => Ok(Self::Trace),
            other => exn::bail!(CliError::invalid_arg(format!(
                "Invalid GOOSE_LOG_LEVEL={other:?}; expected error, warn, info, debug, or trace"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogFormatArg {
    Text,
    Json,
}

impl LogFormatArg {
    pub(crate) fn parse_env(raw: &str) -> exn::Result<Self, CliError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "text" | "plain" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => exn::bail!(CliError::invalid_arg(format!(
                "Invalid GOOSE_LOG_FORMAT={other:?}; expected text or json"
            ))),
        }
    }
}

#[derive(Debug, Parser)]
#[command(
    name = "goose",
    version = goose_control::BUILD_VERSION,
    about = "GooseDB by GeeseLabs — analytical SQL engine: run queries in-process or on a coordinator/worker cluster",
    propagate_version = true,
    override_usage = "goose [OPTIONS] [-c <SQL> | -f <FILE.sql>]\n       goose <COMMAND> [OPTIONS]",
    after_help = SQL_AFTER_HELP
)]
pub struct Cli {
    /// Minimum log level on stderr: error, warn, info, debug, or trace (env: GOOSE_LOG_LEVEL)
    #[arg(long, global = true, value_enum, help_heading = "Diagnostics")]
    pub log_level: Option<LogLevelArg>,
    /// Log output format on stderr: text or json (env: GOOSE_LOG_FORMAT)
    #[arg(long, global = true, value_enum, help_heading = "Diagnostics")]
    pub log_format: Option<LogFormatArg>,
    #[command(flatten)]
    pub files: ConfigFiles,
    #[command(flatten)]
    pub sql: Box<SqlArgs>,
    #[command(subcommand)]
    pub command: Option<Command>,
}

/// Parses `goose` CLI arguments directly without argv rewriting, adding deterministic `-c`
/// guidance when a bare positional argument (such as a SQL string or data file) is passed.
pub fn parse_cli_from<I, T>(args: I) -> Result<Cli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    match Cli::try_parse_from(args) {
        Ok(mut cli) => {
            if let Some(ref cmd) = cli.command {
                // `GlobalConnectionArgs` on `flock` and `job` uses `global = true` so `-C` and
                // `--token` work before or after their sub-subcommands; clap also mirrors global
                // args upward into matching root IDs. Clear those mirrored fields before checking
                // whether any root-only SQL flags were mistakenly supplied alongside a subcommand.
                match cmd {
                    Command::Flock(args)
                        if cli.sql.options.remote == args.remote.to_connection_args() =>
                    {
                        cli.sql.options.remote = ConnectionArgs::default();
                    }
                    Command::Job(args) => {
                        if cli.sql.options.remote == args.remote.to_connection_args() {
                            cli.sql.options.remote = ConnectionArgs::default();
                        }
                        if cli.sql.coordinator_id == args.coordinator_id {
                            cli.sql.coordinator_id = None;
                        }
                    }
                    _ => {}
                }
                if *cli.sql != SqlArgs::default() {
                    return Err(Cli::command().error(
                        ErrorKind::ArgumentConflict,
                        "SQL execution options cannot be combined with a subcommand; pass subcommand flags after the subcommand",
                    ));
                }
            }
            Ok(cli)
        }
        Err(err) => Err(rewrite_positional_error(err)),
    }
}

fn rewrite_positional_error(err: clap::Error) -> clap::Error {
    match err.kind() {
        ErrorKind::InvalidSubcommand => {
            let Some(ContextValue::String(token)) = err.get(ContextKind::InvalidSubcommand) else {
                return err;
            };
            if token == "sql" {
                return positional_hint_error(token);
            }
            if err.get(ContextKind::SuggestedSubcommand).is_some() {
                return err;
            }
            positional_hint_error(token)
        }
        ErrorKind::UnknownArgument => {
            let Some(ContextValue::String(token)) = err.get(ContextKind::InvalidArg) else {
                return err;
            };
            if token.starts_with('-') {
                return err;
            }
            positional_hint_error(token)
        }
        _ => err,
    }
}

fn positional_hint_error(token: &str) -> clap::Error {
    let mut cmd = Cli::command();
    if token == "sql" {
        return cmd.error(
            ErrorKind::InvalidSubcommand,
            "'goose sql' was removed; pass SQL options directly on the root command (for example: goose -c \"SELECT 1\")",
        );
    }
    let example =
        if crate::dataset::format_name(token).is_some() || std::path::Path::new(token).is_file() {
            let escaped = token.replace('\'', "''");
            format!("goose -c \"SELECT * FROM '{escaped}'\"")
        } else if std::path::Path::new(token).is_dir() {
            format!("goose -d \"{token}\" -c \"SHOW TABLES\"")
        } else {
            let escaped = token.replace('"', "\\\"");
            format!("goose -c \"{escaped}\"")
        };
    cmd.error(
        ErrorKind::InvalidSubcommand,
        format!("unexpected positional argument '{token}'; run SQL with: {example}"),
    )
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Serve GooseDB tools over Model Context Protocol stdio
    Mcp(crate::mcp::Options),
    /// Generate shell completion scripts for bash, zsh, fish, or powershell
    Completions(crate::completions::CompletionsArgs),
    /// Open a zero-install local Web Console on 127.0.0.1
    #[command(after_help = CONFIG_ORDER)]
    Ui(Box<UiArgs>),
    /// Serve SQL over HTTP with an embedded console
    #[command(after_help = CONFIG_ORDER)]
    Serve(Box<ServeArgs>),
    /// Join a coordinator as an elastic worker daemon
    #[command(after_help = CONFIG_ORDER)]
    Worker(Box<WorkerArgs>),
    /// Manage jobs on a remote coordinator
    Job(JobArgs),
    /// Operate a remote distributed Flock (status, workers, drain, undrain, reload)
    Flock(FlockArgs),
    /// Create or validate a local Goosefile workspace
    #[command(subcommand)]
    Workspace(crate::workspace_tools::Tools),
}

/// Shared output format selector for management subcommands (`flock`, `job`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TableJsonFormat {
    Table,
    Json,
}

#[derive(Debug, Default, Clone, Args)]
pub struct ConfigFiles {
    /// Read this TOML file after user goose.toml.
    #[arg(
        long,
        global = true,
        value_name = "FILE",
        help_heading = "Configuration"
    )]
    pub config: Option<PathBuf>,
    /// Skip implicit user goose.toml. Explicit --config, GOOSE_* variables and flags still apply.
    #[arg(long, global = true, help_heading = "Configuration")]
    pub no_config: bool,
}

/// Shared local workspace and catalog context flags.
#[derive(Debug, Default, Clone, PartialEq, Eq, Args)]
pub struct ContextArgs {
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
        short = 'd',
        long,
        conflicts_with = "connect",
        value_name = "NAME_OR_PATH"
    )]
    pub catalog: Option<String>,
}

/// Shared remote coordinator connection context (stateless `-C` / `GOOSE_CONNECT` /
/// `[connection.<name>]`).
#[derive(Debug, Default, Clone, PartialEq, Eq, Args)]
pub struct ConnectionArgs {
    /// Remote coordinator target: http(s)://URL or [connection.<name>] (env: GOOSE_CONNECT)
    #[arg(short = 'C', long, value_name = "TARGET", help_heading = "Connection")]
    pub connect: Option<String>,
    /// Bearer token for remote coordinator authentication (env: GOOSE_TOKEN)
    #[arg(
        help_heading = "Network & Auth",
        long,
        value_name = "TOKEN",
        conflicts_with = "token_file",
        allow_hyphen_values = true
    )]
    pub token: Option<String>,
    /// Path to file containing bearer token (env: GOOSE_TOKEN_FILE)
    #[arg(
        help_heading = "Network & Auth",
        long,
        value_name = "PATH",
        conflicts_with = "token"
    )]
    pub token_file: Option<PathBuf>,
}

/// Subcommand-scoped global remote coordinator connection context (propagates to sub-subcommands).
#[derive(Debug, Default, Clone, Args)]
pub struct GlobalConnectionArgs {
    /// Remote coordinator target: http(s)://URL or [connection.<name>] (env: GOOSE_CONNECT)
    #[arg(
        short = 'C',
        long,
        global = true,
        value_name = "TARGET",
        help_heading = "Connection"
    )]
    pub connect: Option<String>,
    /// Bearer token for remote coordinator authentication (env: GOOSE_TOKEN)
    #[arg(
        help_heading = "Network & Auth",
        long,
        global = true,
        value_name = "TOKEN",
        conflicts_with = "token_file",
        allow_hyphen_values = true
    )]
    pub token: Option<String>,
    /// Path to file containing bearer token (env: GOOSE_TOKEN_FILE)
    #[arg(
        help_heading = "Network & Auth",
        long,
        global = true,
        value_name = "PATH",
        conflicts_with = "token"
    )]
    pub token_file: Option<PathBuf>,
}

impl GlobalConnectionArgs {
    pub(crate) fn to_connection_args(&self) -> ConnectionArgs {
        ConnectionArgs {
            connect: self.connect.clone(),
            token: self.token.clone(),
            token_file: self.token_file.clone(),
        }
    }
}

pub(crate) const CONFIG_ORDER: &str = "Configuration (later settings override earlier ones): defaults, ~/.config/goose/goose.toml, --config FILE, GOOSE_* variables and CLI flags. --no-config or GOOSE_NO_CONFIG=1 skips user goose.toml.";

pub(crate) const SQL_AFTER_HELP: &str = "Examples:
  goose                                                       # interactive TUI REPL (or read SQL from stdin when piped)
  goose -c \"SELECT r_name FROM sample.tpch.region ORDER BY r_name\"
  goose -c \"SELECT o_orderstatus, COUNT(*) AS n FROM sample.tpch.orders GROUP BY 1\"
  cat events.jsonl | goose -c \"SELECT * FROM _ WHERE latency_ms > 20\"
  goose -c \"SELECT * FROM 'sales.csv'\" -o sales.parquet
  goose -f report.sql --param region=EUROPE --format markdown
  goose --perf --perf-out profile.html -c \"CALL sample_query('tpch', 6)\"
  goose -C prod --token-file maint.tok --write-origin managed:gooseflow -c \"OPTIMIZE TABLE lake.core.daily_kpi\"
  goose mcp -w Goosefile.toml                                 # MCP 2025-03-26 stdio server
  goose ui                                                    # local Web Console on 127.0.0.1
  goose serve --http 127.0.0.1:8080                           # HTTP coordinator & Web Console
  goose flock status -C http://127.0.0.1:8080                 # inspect remote distributed Flock

Piped output:
  On a TTY, stdout defaults to a formatted table with footer. When stdout is piped or redirected
  without --format, stdout defaults to headerless, borderless TSV (pass --header to add headers).

Configuration (later settings override earlier ones): defaults, ~/.config/goose/goose.toml, --config FILE, GOOSE_* variables and CLI flags. --no-config or GOOSE_NO_CONFIG=1 skips user goose.toml.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    Table,
    #[value(alias = "md")]
    Markdown,
    Csv,
    Tsv,
    Json,
    #[value(alias = "ndjson")]
    Jsonl,
}

impl<'de> Deserialize<'de> for OutputFormat {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = String::deserialize(d)?;
        Self::from_str(&value, true).map_err(|_| serde::de::Error::custom("unknown output format"))
    }
}

impl OutputFormat {
    pub(crate) const fn names() -> &'static [&'static str] {
        &["table", "markdown", "csv", "tsv", "json", "jsonl"]
    }

    pub(crate) fn name(self) -> String {
        self.to_possible_value()
            .expect("output format name")
            .get_name()
            .to_owned()
    }

    pub fn parse(s: &str) -> exn::Result<Self, CliError> {
        Self::from_str(s, true).map_err(|error| CliError::invalid_arg(error).into())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ShuffleModeArg {
    Auto,
    #[value(name = "direct-tcp", alias = "direct_tcp")]
    #[serde(alias = "direct_tcp")]
    DirectTcp,
    #[value(name = "object-store", alias = "object_store")]
    #[serde(alias = "object_store")]
    ObjectStore,
}

impl From<ShuffleModeArg> for goose_exec::ShuffleMode {
    fn from(value: ShuffleModeArg) -> Self {
        match value {
            ShuffleModeArg::Auto => goose_exec::ShuffleMode::Auto,
            ShuffleModeArg::DirectTcp => goose_exec::ShuffleMode::DirectTcp,
            ShuffleModeArg::ObjectStore => goose_exec::ShuffleMode::ObjectStore,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ShuffleCompressionArg {
    Auto,
    #[value(alias = "on")]
    #[serde(alias = "on")]
    Always,
    #[value(alias = "off")]
    #[serde(alias = "off")]
    Never,
}

impl From<ShuffleCompressionArg> for goose_exec::ShuffleWireCompression {
    fn from(value: ShuffleCompressionArg) -> Self {
        match value {
            ShuffleCompressionArg::Auto => goose_exec::ShuffleWireCompression::Auto,
            ShuffleCompressionArg::Always => goose_exec::ShuffleWireCompression::Always,
            ShuffleCompressionArg::Never => goose_exec::ShuffleWireCompression::Never,
        }
    }
}

#[derive(Debug, Default, PartialEq, Eq, Args)]
pub struct ExecutionArgs {
    /// Number of morsel execution driver threads (env: GOOSE_THREADS)
    #[arg(help_heading = "Execution & Output", long, value_name = "N")]
    pub threads: Option<usize>,
    /// Per-query execution memory limit (e.g. 512MiB, 4GiB; env: GOOSE_MEMORY_LIMIT)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub memory_limit: Option<ByteSize>,
    /// Disposable scratch space for cache, operator spill, and server query results.
    /// In SQL mode the explicit flag also retains foreground results as <query_id>.goose.
    /// The server clears its previous results at startup (env: GOOSE_SCRATCH_DIR).
    #[arg(help_heading = "Execution & Output", long, value_name = "DIR")]
    pub scratch_dir: Option<PathBuf>,
}

#[derive(Debug, Default, PartialEq, Eq, Args)]
pub struct ObjectCacheArgs {
    /// Local object-cache directory, or `auto` for `goose-cache` on mounted cloud instance
    /// storage (NVMe). Defaults to `<scratch-dir>/cache`. Without a scratch directory, `serve`
    /// and `worker` default to `auto` and other commands use no disk cache (env:
    /// GOOSE_CACHE_DIR)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "DIR",
        hide_short_help = true
    )]
    pub cache_dir: Option<PathBuf>,
    /// Disk cache capacity (e.g. 1GiB, 10GiB). 0 disables the object cache even with a cache
    /// or scratch directory (env: GOOSE_CACHE_DISK)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub cache_disk: Option<ByteSize>,
    /// In-memory cache capacity (e.g. 256MiB, 2GiB; env: GOOSE_CACHE_MEMORY)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub cache_memory: Option<ByteSize>,
}
