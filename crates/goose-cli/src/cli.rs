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
pub(crate) mod shorthand;
pub(crate) mod sql_args;

use std::path::PathBuf;

use clap::Args;
use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use serde::Deserialize;
use serde::Serialize;

pub use self::cluster_args::FlockCommand;
pub use self::cluster_args::JobArgs;
pub use self::cluster_args::JobCommand;
pub use self::cluster_args::ServeArgs;
pub use self::cluster_args::WorkerArgs;
pub use self::cluster_args::WorkerCommand;
pub use self::cluster_args::WorkerDrainArgs;
pub use self::cluster_args::WorkerListArgs;
pub use self::cluster_args::WorkerRemoteArgs;
pub use self::cluster_args::WorkerTransportArg;
pub use self::cluster_args::WorkerUndrainArgs;
pub(crate) use self::shorthand::bind_file_explore_views;
pub(crate) use self::shorthand::file_source_sql;
pub use self::shorthand::parse_cli_from;
pub(crate) use self::shorthand::preview_row_limit;
pub(crate) use self::shorthand::render_dir_inventory;
pub use self::sql_args::CopyArgs;
pub use self::sql_args::CopyFormat;
pub use self::sql_args::ExploreTarget;
pub use self::sql_args::InputFormatArg;
pub use self::sql_args::SqlArgs;
pub use self::sql_args::SqlOptions;
pub use self::sql_args::UiArgs;
pub use self::sql_args::WriteOriginArg;
pub(crate) use self::sql_args::agent_mode_is_explicit;
pub(crate) use self::sql_args::decide_json_errors;
pub(crate) use self::sql_args::json_error_mode;
pub(crate) use self::sql_args::resolve_agent_mode;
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
    override_usage = "goose [OPTIONS] <COMMAND>\n       goose [OPTIONS] \"<SQL>\"    # same as `goose sql \"<SQL>\"`\n       goose [OPTIONS] <FILE>     # same as `goose sql <FILE>`",
    after_help = r#"`goose "<SQL>"` and `goose <FILE>` run `goose sql` directly; see `goose sql --help` for
query options such as --format, --perf and -C/--connect.

Examples:
  goose                                                       # interactive TUI REPL
  goose data.parquet                                          # preview file (TUI explorer on TTY)
  cat events.jsonl | goose "SELECT * FROM _ WHERE latency_ms > 20"  # piped stdin as `_`
  goose "SELECT o_orderstatus, COUNT(*) AS n FROM sample.tpch.orders GROUP BY 1"
  goose --perf --perf-out profile.html "CALL sample_query('tpch', 6)"
  goose inspect data.parquet --sample 5                       # schema, stats & top values
  goose copy raw.csv clean.parquet --compression zstd         # file/table/stdio copy & conversion
  goose diff before.parquet after.parquet --key id            # schema, summary & row diff
  goose mcp -w Goosefile.toml                                 # MCP 2025-03-26 stdio server
  goose ui                                                    # local Web Console on 127.0.0.1
  goose serve --http 127.0.0.1:8080                           # HTTP coordinator & Web Console"#
)]
pub struct Cli {
    /// Minimum log level on stderr: error, warn, info, debug, or trace (env: GOOSE_LOG_LEVEL)
    #[arg(long, global = true, value_enum, help_heading = "Diagnostics")]
    pub log_level: Option<LogLevelArg>,
    /// Log output format on stderr: text or json (env: GOOSE_LOG_FORMAT)
    #[arg(long, global = true, value_enum, help_heading = "Diagnostics")]
    pub log_format: Option<LogFormatArg>,
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Serve GooseDB tools over Model Context Protocol stdio
    Mcp(crate::mcp::Options),
    /// Inspect a local file, directory, stdin (`-`), or workspace relation
    Inspect(crate::inspect::Inspect),
    /// Compare schemas, summaries, and rows across two files, URIs, or relations
    Diff(crate::diff::DiffArgs),
    /// Copy or convert between files, remote URIs, tables, and stdio (`-`)
    Copy(Box<CopyArgs>),
    /// Generate shell completion scripts for bash, zsh, fish, or powershell
    Completions(crate::completions::CompletionsArgs),
    /// Run SQL or open a local or remote SQL REPL
    #[command(after_help = SQL_AFTER_HELP)]
    Sql(Box<SqlArgs>),
    /// Open a zero-install local Web Console on 127.0.0.1
    #[command(after_help = CONFIG_ORDER)]
    Ui(Box<UiArgs>),
    /// Serve SQL over HTTP with an embedded console
    #[command(after_help = CONFIG_ORDER)]
    Serve(Box<ServeArgs>),
    /// Join a coordinator as an elastic worker or manage registered workers
    #[command(after_help = CONFIG_ORDER)]
    Worker(Box<WorkerArgs>),
    /// Manage jobs on a remote coordinator
    Job(JobArgs),
    /// Manage shared local Flocks (up, ls, status, down, profiles)
    #[command(subcommand)]
    Flock(FlockCommand),
    /// Create, check, diff, or reload a Goosefile workspace
    #[command(subcommand)]
    Workspace(crate::workspace_tools::Tools),
}

/// Shared output format selector for management subcommands (`flock`, `worker`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum TableJsonFormat {
    Table,
    Json,
}

#[derive(Debug, Default, Args)]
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

pub(crate) const CONFIG_ORDER: &str = "Configuration (later settings override earlier ones): defaults, ~/.config/goose/goose.toml, --config FILE, GOOSE_* variables and CLI flags. --no-config or GOOSE_NO_CONFIG=1 skips user goose.toml.";

pub(crate) const SQL_AFTER_HELP: &str = "Examples:
  goose sql                                                   # interactive TUI REPL
  goose sql data.parquet                                      # preview or explore a data file
  goose sql \"SELECT r_name FROM sample.tpch.region ORDER BY r_name\"   # run one query and exit
  goose sql \"SELECT o_orderstatus, COUNT(*) AS n FROM sample.tpch.orders GROUP BY 1\"
  cat events.jsonl | goose sql \"SELECT * FROM _ WHERE status >= 500\"  # query piped stdin
  goose sql -f report.sql --param region=EUROPE --format markdown
  goose sql --perf --perf-out report.html \"CALL sample_query('tpch', 6)\"
  goose -C prod --token-file maint.tok --write-origin managed:gooseflow \"OPTIMIZE TABLE lake.core.daily_kpi\"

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

#[derive(Debug, Default, Args)]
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

#[derive(Debug, Default, Args)]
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

#[derive(Args, Default)]
pub struct ConnectionArgs {
    #[command(flatten)]
    pub files: ConfigFiles,
    /// Remote coordinator target: http(s)://URL, flock://<name>, or [connection.<name>] (env:
    /// GOOSE_CONNECT)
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
