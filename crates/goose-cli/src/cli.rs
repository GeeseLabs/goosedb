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

use std::path::PathBuf;

use clap::Args;
use clap::Parser;
use clap::Subcommand;
use clap::ValueEnum;
use serde::Deserialize;
use serde::Serialize;

use crate::config::ByteSize;
use crate::config::DurationSecs;
use crate::error::CliError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LogLevelArg {
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl LogLevelArg {
    pub fn parse_env(raw: &str) -> exn::Result<Self, CliError> {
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
    pub fn parse_env(raw: &str) -> exn::Result<Self, CliError> {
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
    after_help = r#"Examples:
  goose
  goose "SELECT 1"
  goose -c "SELECT * FROM 'data.parquet' LIMIT 10"
  goose -w Goosefile.toml --profile prod "SHOW CATALOGS"
  goose --agent -c "SELECT * FROM 'data.parquet'"
  goose --connect flock://dev "SELECT 1"
  goose sql ./warehouse
  goose ui
  goose serve --http 127.0.0.1:8080"#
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
        if matches!(
            arg,
            "--no-config"
                | "--agent"
                | "--no-agent"
                | "--no-header"
                | "--no-headers"
                | "--timing"
                | "--no-timing"
                | "--no-workspace"
                | "--explain"
                | "--perf"
                | "--detach"
                | "--allow-local-paths"
                | "--read-only"
                | "-v"
                | "--verbose"
        ) {
            index += 1;
        } else if matches!(
            arg,
            "-w" | "--workspace"
                | "--format"
                | "--catalog"
                | "--connect"
                | "--url"
                | "--token"
                | "--token-file"
                | "--config"
                | "--input"
                | "--param"
                | "--coordinator-id"
                | "--max-rows"
                | "--profile"
                | "--node-size"
                | "--threads"
                | "--memory-limit"
                | "--scratch-dir"
                | "--cache-dir"
                | "--cache-disk"
                | "--cache-memory"
                | "--tag"
                | "--log-level"
                | "--log-format"
        ) {
            index += 2;
        } else if (arg.starts_with("-w") && arg.len() > 2)
            || [
                "--workspace=",
                "--format=",
                "--catalog=",
                "--connect=",
                "--url=",
                "--token=",
                "--token-file=",
                "--config=",
                "--input=",
                "--param=",
                "--coordinator-id=",
                "--max-rows=",
                "--profile=",
                "--node-size=",
                "--threads=",
                "--memory-limit=",
                "--scratch-dir=",
                "--cache-dir=",
                "--cache-disk=",
                "--cache-memory=",
                "--tag=",
                "--log-level=",
                "--log-format=",
            ]
            .iter()
            .any(|flag| arg.starts_with(flag))
        {
            index += 1;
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
    const VALUE_OPTIONS: &[&str] = &[
        "-w",
        "--workspace",
        "--profile",
        "--connect",
        "--config",
        "--input",
        "--param",
        "--coordinator-id",
        "--token",
        "--token-file",
        "--format",
        "--max-rows",
        "--threads",
        "--memory-limit",
        "--scratch-dir",
        "--cache-dir",
        "--cache-disk",
        "--cache-memory",
        "--log-level",
        "--log-format",
        "-f",
        "--file",
        "-c",
        "--command",
    ];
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
        } else if !inline_value && VALUE_OPTIONS.contains(&option) {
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

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Serve GooseDB tools over Model Context Protocol stdio
    Mcp(crate::mcp::Options),
    /// Inspect a local file, directory or workspace relation
    Inspect(crate::inspect::Inspect),
    /// Copy a local file or stdin into a local or remote table
    Copy(Box<CopyArgs>),
    /// Run SQL or open a local or remote SQL REPL
    #[command(after_help = CONFIG_ORDER)]
    Sql(Box<SqlArgs>),
    /// Measure a single local query with a timeline and CPU samples
    Perf(crate::profile::Args),
    /// Open a zero-install local Web workbench on 127.0.0.1
    #[command(after_help = CONFIG_ORDER)]
    Ui(Box<UiArgs>),
    /// Serve SQL over HTTP with an embedded console
    #[command(after_help = CONFIG_ORDER)]
    Serve(Box<ServeArgs>),
    /// Join a coordinator as an elastic worker
    #[command(after_help = CONFIG_ORDER)]
    Worker(WorkerArgs),
    /// Manage jobs on a remote coordinator
    Job(JobArgs),
    /// Manage shared local Flocks (start, inspect, stop)
    #[command(subcommand)]
    Flock(FlockCommand),
    /// Inspect the effective client configuration
    #[command(subcommand)]
    Config(ConfigCommand),
    /// Create, check, inspect, or save a Goosefile
    #[command(subcommand)]
    Workspace(crate::workspace_tools::Tools),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum FlockOutputFormat {
    Table,
    Json,
}

#[derive(Debug, Subcommand)]
pub enum FlockCommand {
    /// List recommended physical Flock node sizes or validate a local capacity request
    Profiles {
        /// Optional physical node-size preset to resolve (dev, small, medium, large)
        #[arg(long)]
        node_size: Option<String>,
        /// Execution threads per node
        #[arg(long, value_name = "N")]
        threads: Option<usize>,
        /// Memory limit per node (e.g. 2GiB, 512MiB)
        #[arg(long, value_name = "SIZE")]
        memory_limit: Option<ByteSize>,
        /// Number of static local workers (default 0)
        #[arg(long, default_value_t = 0)]
        workers: usize,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    /// Start a shared local Flock with physical resource limits and optional idle shutdown
    Up {
        /// Lowercase Flock name (used with `--connect flock://<NAME>`)
        name: String,
        /// Recommended physical node-size preset (dev, small, medium, large); explicit flags
        /// override it
        #[arg(long)]
        node_size: Option<String>,
        /// Execution threads per node (defaults to node size or host share)
        #[arg(long, value_name = "N")]
        threads: Option<usize>,
        /// Memory limit per node (e.g. 2GiB, 512MiB; defaults to node size or unlimited)
        #[arg(long, value_name = "SIZE")]
        memory_limit: Option<ByteSize>,
        /// Number of static local workers (default 0: coordinator-only pool)
        #[arg(long, default_value_t = 0)]
        workers: usize,
        /// Idle shutdown timeout (default 300s; e.g. 30s, 5m, or integer seconds; 0 disables idle
        /// auto-exit)
        #[arg(long, default_value = "300s", value_name = "DURATION")]
        idle_exit: DurationSecs,
        /// Optional server Goosefile loaded by the coordinator
        #[arg(short = 'w', long, value_name = "PATH_OR_URI")]
        workspace: Option<String>,
        /// Watch the workspace file for changes and automatically reload
        #[arg(long)]
        watch: bool,
        /// Accept PostgreSQL clients on this loopback port; the password is the Flock's reader
        /// token and 0 picks a free port
        #[arg(long, value_name = "PORT")]
        pg_port: Option<u16>,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    /// List running local Flocks
    Ls {
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    /// Show live coordinator and worker status for a local Flock
    Status {
        name: String,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    /// Stop a running local Flock and clean up its scratch state
    Down {
        name: String,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<FlockOutputFormat>,
    },
    #[command(hide = true, name = "_serve")]
    ServeInternal {
        #[arg(long)]
        name: String,
        #[arg(long)]
        node_size: Option<String>,
        #[arg(long)]
        threads: usize,
        #[arg(long)]
        memory_bytes: Option<usize>,
        #[arg(long)]
        workers: usize,
        #[arg(long)]
        idle_exit: u64,
        #[arg(long)]
        state_dir: PathBuf,
        #[arg(long)]
        workspace: Option<String>,
        #[arg(long)]
        watch: bool,
        #[arg(long)]
        pg_port: Option<u16>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum ConfigExportFormat {
    #[default]
    Toml,
    Json,
}

#[derive(Debug, Default, Args)]
pub struct ConfigExportArgs {
    #[command(flatten)]
    pub files: ConfigFiles,
    /// Export format (toml or json)
    #[arg(long, value_enum, default_value_t = ConfigExportFormat::Toml)]
    pub format: ConfigExportFormat,
    /// Write exported configuration to a file instead of stdout
    #[arg(short = 'o', long, value_name = "FILE")]
    pub output: Option<PathBuf>,
    /// Export server configuration layer (including [server], [access], [pool], and --grant)
    #[arg(long)]
    pub server: bool,
    /// Explicit location grants to validate and include in [server].grants
    /// (repeatable, format: `<r|rw|m>:<path-or-uri>`, e.g. `rw:s3://bucket/prefix/*`)
    #[arg(long = "grant", value_name = "GRANT")]
    pub grants: Vec<String>,
}

#[derive(Debug, Subcommand)]
pub enum ConfigCommand {
    /// Show the effective SQL client settings and where they came from
    #[command(after_help = CONFIG_ORDER)]
    Show(Box<SqlOptions>),
    /// Export effective configuration as redacted TOML or JSON (without inline secrets)
    #[command(after_help = CONFIG_ORDER)]
    Export(Box<ConfigExportArgs>),
}

#[derive(Debug, Default, Args)]
pub struct ConfigFiles {
    /// Read this TOML file after the system, user and project files.
    #[arg(
        long,
        global = true,
        value_name = "FILE",
        help_heading = "Configuration"
    )]
    pub config: Option<PathBuf>,
    /// Skip implicit config files. Explicit files, GOOSE_* variables and flags still apply.
    #[arg(long, global = true, help_heading = "Configuration")]
    pub no_config: bool,
}

pub const CONFIG_ORDER: &str = "Configuration (later settings override earlier ones): defaults, /etc/goose/config.toml, user config.toml, ./goose.toml, --config FILE, GOOSE_* variables, command-line flags. --no-config or GOOSE_NO_CONFIG=1 disables implicit files.";

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum OutputFormat {
    Box,
    Table,
    Markdown,
    Agent,
    Json,
    #[value(alias = "ndjson")]
    Jsonl,
    Csv,
    Tsv,
    Line,
    #[value(alias = "vertical")]
    Expanded,
}

impl<'de> Deserialize<'de> for OutputFormat {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let value = String::deserialize(d)?;
        Self::from_str(&value, true).map_err(|_| serde::de::Error::custom("unknown output format"))
    }
}

impl OutputFormat {
    pub const fn names() -> &'static [&'static str] {
        &[
            "box", "table", "markdown", "csv", "tsv", "json", "agent", "jsonl", "ndjson", "line",
            "expanded", "vertical",
        ]
    }

    pub fn name(self) -> String {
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
    #[arg(help_heading = "Execution & Output", long, value_name = "DIR")]
    pub cache_dir: Option<PathBuf>,
    /// Disk cache capacity (e.g. 1GiB, 10GiB). 0 disables the object cache even with a cache
    /// or scratch directory (env: GOOSE_CACHE_DISK)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub cache_disk: Option<ByteSize>,
    /// In-memory cache capacity (e.g. 256MiB, 2GiB; env: GOOSE_CACHE_MEMORY)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub cache_memory: Option<ByteSize>,
}

#[derive(Args, Default)]
pub struct ConnectionArgs {
    #[command(flatten)]
    pub files: ConfigFiles,
    /// Remote coordinator target: http(s)://URL, flock://<name>, or [connection.<name>] (env:
    /// GOOSE_CONNECT)
    #[arg(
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

#[derive(Args)]
pub struct JobArgs {
    #[command(flatten)]
    pub remote: ConnectionArgs,
    /// Send the original coordinator ID. A replacement can serve durable job status and results.
    #[arg(long, global = true, value_name = "ID", help_heading = "Connection")]
    pub coordinator_id: Option<String>,
    /// Include full query plans and execution profiles in job JSON output
    #[arg(short = 'v', long, global = true, help_heading = "Output")]
    pub verbose: bool,
    #[command(subcommand)]
    pub operation: JobCommand,
}

impl std::fmt::Debug for JobArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JobArgs")
            .field("operation", &self.operation)
            .finish_non_exhaustive()
    }
}

pub(crate) fn parse_job_reference(raw: &str) -> Result<String, String> {
    crate::job_ref::JobSpec::parse(raw)
        .map(|_| raw.trim().to_owned())
        .map_err(|_| "Expected a job ID, <connection>:<job_id>, @last or @<tag>".to_owned())
}

#[derive(Debug, Subcommand)]
pub enum JobCommand {
    /// List recent jobs visible to the caller
    Ls,
    /// Print job metadata as JSON
    Show {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
    },
    /// Wait until the job finishes and print its status
    Wait {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
    },
    /// Request cancellation of a job
    Cancel {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
    },
    /// Wait for the result and write it in the selected format
    Result {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
        #[arg(long, value_enum)]
        format: Option<OutputFormat>,
    },
    /// Fetch a bounded page of a retained job result
    Preview {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
        /// Maximum rows to return (default 10)
        #[arg(long, default_value_t = 10)]
        limit: usize,
        /// Starting row offset (default 0)
        #[arg(long, default_value_t = 0)]
        offset: usize,
        #[arg(long, value_enum)]
        format: Option<OutputFormat>,
    },
    /// Query a retained result on its coordinator, read as the table `prior`
    Sql {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
        /// Read-only SQL over the retained result
        #[arg(value_name = "SQL", allow_hyphen_values = true)]
        sql: String,
        /// Table name bound to the retained result
        #[arg(long, default_value = "prior", value_name = "NAME")]
        alias: String,
        #[arg(long, value_enum)]
        format: Option<OutputFormat>,
    },
    /// Download a retained result into the local cache and print its path as JSON
    Fetch {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
        #[command(flatten)]
        cache: ObjectCacheArgs,
    },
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
pub const AGENT_ENV_VARS: &[&str] = &[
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
pub fn detect_agent_env() -> Option<&'static str> {
    let ctx = goose_ir::GlobalContext::current();
    AGENT_ENV_VARS.iter().copied().find(|&key| {
        ctx.non_empty_env(key)
            .is_some_and(|value| !is_falsy_env(&value))
    })
}

/// Resolves whether agent mode is enabled and describes the winning configuration source.
pub fn resolve_agent_mode(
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
    if let Some(raw) = crate::config::non_empty_env("GOOSE_AGENT_MODE") {
        return match raw.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Ok((true, "environment".to_owned())),
            "0" | "false" | "no" | "off" => Ok((false, "environment".to_owned())),
            _ => exn::bail!(CliError::invalid_arg(
                "GOOSE_AGENT_MODE expects true, false, 1 or 0"
            )),
        };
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

#[derive(Args)]
pub struct ServeArgs {
    /// Store query history in a private local directory (default: history/ under --scratch-dir).
    #[arg(help_heading = "Workspace & Data", long, value_name = "DIR")]
    pub history_dir: Option<PathBuf>,
    /// Generate a temporary client token and print it once to stderr.
    #[arg(help_heading = "Network & Auth", long, conflicts_with_all = ["insecure_no_auth", "token", "token_file"])]
    pub dev_token: bool,
    /// Explicitly serve without client authentication (env: GOOSE_INSECURE_NO_AUTH).
    #[arg(help_heading = "Network & Auth", long)]
    pub insecure_no_auth: bool,
    /// Worker keys, one per line, primary first (env: GOOSE_CLUSTER_TOKEN_FILE).
    #[arg(help_heading = "Network & Auth", long, value_name = "PATH")]
    pub cluster_token_file: Option<PathBuf>,
    /// Read a declarative workspace from a file or URI (env: GOOSE_WORKSPACE).
    #[arg(
        help_heading = "Workspace & Data",
        short = 'w',
        long,
        value_name = "FILE"
    )]
    pub workspace: Option<String>,
    /// Select a named workspace profile overlay (env: GOOSE_PROFILE).
    #[arg(help_heading = "Workspace & Data", long, value_name = "NAME")]
    pub profile: Option<String>,
    /// Watch the workspace and configuration files for changes and automatically reload.
    #[arg(help_heading = "Workspace & Data", long)]
    pub watch: bool,

    /// Optional local warehouse directory, `:memory:`, or remote catalog URI
    /// to auto-discover on startup and use as the default `CREATE TABLE` location (env:
    /// GOOSE_CATALOG)
    #[arg(
        help_heading = "Workspace & Data",
        long = "catalog",
        value_name = "CATALOG",
        conflicts_with = "catalog"
    )]
    pub catalog_flag: Option<String>,
    /// Positional catalog path or URI (equivalent to `--catalog <CATALOG>`)
    #[arg(value_name = "CATALOG", conflicts_with = "catalog_flag")]
    pub catalog: Option<String>,
    /// Permit SQL and API access to all local filesystem paths (env: GOOSE_ALLOW_LOCAL_PATHS).
    #[arg(help_heading = "Workspace & Data", long)]
    pub allow_local_paths: bool,
    /// Grant explicit read (`r:`) or read-write (`rw:`) access to a local path or remote URI
    /// prefix (repeatable, e.g. `--grant "rw:s3://bucket/prefix/*"`; env: GOOSE_GRANTS).
    /// Maintain (`m:`) grants are parsed and remain write-denied until MAINTAIN privilege wiring.
    #[arg(
        help_heading = "Workspace & Data",
        long = "grant",
        value_name = "GRANT"
    )]
    pub grants: Vec<String>,
    /// Restrict API and SQL execution to read-only queries and disable client workspace/notebook
    /// writes (env: GOOSE_READ_ONLY).
    #[arg(help_heading = "Network & Auth", long)]
    pub read_only: bool,
    /// Allow a specific CORS origin. Repeat the option or separate origins with commas.
    #[arg(help_heading = "Network & Auth", long, value_delimiter = ',')]
    pub cors_allow_origin: Vec<String>,
    #[command(flatten)]
    pub files: ConfigFiles,
    /// Automatically compact fragmented Iceberg tables while the server has zero active queries
    #[arg(hide = true, long)]
    pub auto_compact: bool,
    #[command(flatten)]
    pub cache: ObjectCacheArgs,
    /// Require bearer authorization on API routes (env: GOOSE_TOKEN)
    #[arg(
        help_heading = "Network & Auth",
        long,
        value_name = "TOKEN",
        conflicts_with = "token_file",
        allow_hyphen_values = true
    )]
    pub token: Option<String>,
    /// Load required server bearer authorization from file (env: GOOSE_TOKEN_FILE)
    #[arg(
        help_heading = "Network & Auth",
        long,
        value_name = "PATH",
        conflicts_with = "token"
    )]
    pub token_file: Option<PathBuf>,
    /// Default job execution deadline (e.g. 30s, 5m, or integer seconds; env:
    /// GOOSE_DEFAULT_TIMEOUT)
    #[arg(
        help_heading = "Execution & Output",
        long = "default-timeout",
        alias = "default-timeout-secs",
        value_name = "DURATION"
    )]
    pub default_timeout: Option<DurationSecs>,
    /// Default estimated scan byte limit (e.g. 10GiB; env: GOOSE_DEFAULT_MAX_SCAN)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub default_max_scan: Option<ByteSize>,
    /// Max rows allowed when reusing an upstream notebook cell result (default: 1000000; env:
    /// GOOSE_MAX_CELL_INPUT_ROWS)
    #[arg(help_heading = "Execution & Output", long, value_name = "ROWS")]
    pub max_cell_input_rows: Option<usize>,
    /// Max logical bytes allowed when reusing an upstream notebook cell result (default: 128MiB;
    /// env: GOOSE_MAX_CELL_INPUT_BYTES)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub max_cell_input_bytes: Option<ByteSize>,
    /// Coordinator query result cache budget; 0 disables it (default: 64MiB, at most 1/16 of the
    /// memory limit; env: GOOSE_RESULT_CACHE_BYTES)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub result_cache_bytes: Option<ByteSize>,
    /// Maximum staged upload size (default 4 GiB with storage, otherwise the inline limit)
    #[arg(long, value_name = "SIZE")]
    pub max_upload_bytes: Option<ByteSize>,
    /// Directory for saving/loading plain-text `.goose.sql` notebooks (defaults to `<Goosefile
    /// dir>/notebooks` when `-w` is used; env: GOOSE_NOTEBOOKS_DIR)
    #[arg(help_heading = "Storage & Workspace", long, value_name = "DIR")]
    pub notebooks_dir: Option<PathBuf>,
    /// HTTP API + Embedded Console bind address (default: 127.0.0.1:8080; env: GOOSE_HTTP_ADDR)
    #[arg(
        help_heading = "Network & Auth",
        long,
        visible_alias = "listen",
        alias = "bind",
        value_name = "HOST:PORT"
    )]
    pub http: Option<String>,
    /// Accept PostgreSQL clients on this port of the HTTP bind address; the password is a client
    /// token and 0 picks a free port (default: off; env: GOOSE_PG_PORT)
    #[arg(help_heading = "Network & Auth", long, value_name = "PORT")]
    pub pg_port: Option<u16>,
    /// Adaptive scale-out scan threshold when warm workers exist (e.g. 64MiB; env:
    /// GOOSE_SCALE_OUT_THRESHOLD)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub scale_out_threshold: Option<ByteSize>,
    /// Require workers above this estimated scan size (env: GOOSE_MAX_LOCAL_SCAN)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub max_local_scan: Option<ByteSize>,
    /// Distributed shuffle transfer strategy: auto (direct TCP when all workers expose direct
    /// TCP, object_store automatically for multi-worker tunnel pools), direct_tcp, or
    /// object_store (default: auto; env: GOOSE_SHUFFLE_MODE)
    #[arg(help_heading = "Execution & Output", long, value_enum)]
    pub shuffle_mode: Option<ShuffleModeArg>,
    /// Inter-worker TCP shuffle wire compression policy: auto, always/on, or never/off
    /// (default: auto; env: GOOSE_SHUFFLE_COMPRESSION)
    #[arg(help_heading = "Execution & Output", long, value_enum)]
    pub shuffle_compression: Option<ShuffleCompressionArg>,
    /// Remote object-store shuffle root URI (e.g. `s3://bucket/_goose_shuffle`; env:
    /// GOOSE_SHUFFLE_URI; defaults to `<warehouse>/_goose_shuffle` for remote warehouses; use
    /// --scratch-dir for local node spill and cache)
    #[arg(help_heading = "Execution & Output", long, value_name = "URI")]
    pub shuffle_uri: Option<String>,
    /// Remote object-store operator spill root URI (e.g. `s3://bucket/_goose_spill`; env:
    /// GOOSE_REMOTE_SPILL_URI; enables tiered or diskless remote spill)
    #[arg(help_heading = "Execution & Output", long, value_name = "URI")]
    pub remote_spill_uri: Option<String>,
    /// Log a structured slow-query warning and increment `goose_slow_queries_total` for queries
    /// whose wall time meets or exceeds this threshold in milliseconds (env: GOOSE_SLOW_QUERY_MS)
    #[arg(help_heading = "Execution & Output", long, value_name = "MS")]
    pub slow_query_ms: Option<u64>,
    /// Maximum concurrent queries executing on this coordinator (defaults to hardware-adaptive
    /// `min(cpus * 2, mem_bytes / 512 MiB).max(1)`; env: GOOSE_MAX_CONCURRENT_JOBS)
    #[arg(help_heading = "Execution & Output", long, value_name = "N")]
    pub max_concurrent_jobs: Option<usize>,
    /// Maximum queued jobs waiting for an execution slot before returning HTTP 429 (defaults to
    /// `max(4, max_concurrent_jobs * 4)`; env: GOOSE_MAX_QUEUED_JOBS)
    #[arg(help_heading = "Execution & Output", long, value_name = "N")]
    pub max_queued_jobs: Option<usize>,
    /// Remote coordinator state root (GOOSE_STATE_URI).
    #[arg(long, value_name = "REMOTE_URI")]
    pub state_uri: Option<String>,
    /// Job and result storage (default auto, GOOSE_JOB_STORE_TIER).
    #[arg(long, value_parser = ["auto", "memory", "scratch", "object-store"])]
    pub job_store_tier: Option<String>,
    /// Maximum duration to drain in-flight queries on SIGTERM/shutdown (default: 25s; e.g. 30s,
    /// 5m, or integer seconds; env: GOOSE_DRAIN_TIMEOUT)
    #[arg(
        help_heading = "Execution & Output",
        long = "drain-timeout",
        alias = "drain-timeout-secs",
        value_name = "DURATION"
    )]
    pub drain_timeout: Option<DurationSecs>,
    /// Self-exit cleanly with code 0 after being idle (0 active queries and jobs) for this
    /// duration (e.g. 30s, 5m, or integer seconds; env: GOOSE_IDLE_EXIT)
    #[arg(help_heading = "Execution & Output", long, value_name = "DURATION")]
    pub idle_exit: Option<DurationSecs>,
    #[command(flatten)]
    pub common: ExecutionArgs,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerTransportArg {
    /// Direct TCP listener for coordinator RPCs and peer-to-peer shuffle (default).
    Direct,
    /// Outbound WebSocket control channel to the coordinator with no inbound TCP port required.
    Tunnel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum WorkerOutputFormat {
    Table,
    Json,
}

#[derive(Debug, Default, Args)]
pub struct WorkerRemoteArgs {
    /// Remote coordinator target: http(s)://URL, flock://<name>, or [connection.<name>] (env:
    /// GOOSE_CONNECT)
    #[arg(long, value_name = "TARGET", help_heading = "Connection")]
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

#[derive(Debug, Args)]
pub struct WorkerListArgs {
    #[command(flatten)]
    pub remote: WorkerRemoteArgs,
    /// Output format (table or json)
    #[arg(long, value_enum, default_value_t = WorkerOutputFormat::Table)]
    pub format: WorkerOutputFormat,
}

#[derive(Debug, Args)]
pub struct WorkerDrainArgs {
    /// Worker identifier to drain
    pub id: String,
    #[command(flatten)]
    pub remote: WorkerRemoteArgs,
    /// Wait until active stages on the worker drain to zero
    #[arg(long)]
    pub wait: bool,
    /// Maximum duration to wait when --wait is enabled (default: 60s; e.g. 30s, 5m, or seconds)
    #[arg(long, value_name = "DURATION")]
    pub timeout: Option<DurationSecs>,
    /// Output format (table or json)
    #[arg(long, value_enum, default_value_t = WorkerOutputFormat::Table)]
    pub format: WorkerOutputFormat,
}

#[derive(Debug, Args)]
pub struct WorkerUndrainArgs {
    /// Worker identifier to restore to healthy state
    pub id: String,
    #[command(flatten)]
    pub remote: WorkerRemoteArgs,
    /// Output format (table or json)
    #[arg(long, value_enum, default_value_t = WorkerOutputFormat::Table)]
    pub format: WorkerOutputFormat,
}

#[derive(Debug, Subcommand)]
pub enum WorkerCommand {
    /// List registered workers on a coordinator
    #[command(alias = "ls")]
    List(WorkerListArgs),
    /// Drain a worker so it stops receiving new query fragments
    Drain(WorkerDrainArgs),
    /// Restore a draining worker back to healthy schedulable state
    Undrain(WorkerUndrainArgs),
}

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct WorkerArgs {
    #[command(subcommand)]
    pub command: Option<WorkerCommand>,
    /// Worker keys, one per line, primary first (env: GOOSE_CLUSTER_TOKEN_FILE).
    #[arg(help_heading = "Network & Auth", long, value_name = "PATH")]
    pub cluster_token_file: Option<PathBuf>,
    #[command(flatten)]
    pub files: ConfigFiles,
    /// Optional single local scratch directory (derives `<DIR>/cache` and `<DIR>/spill` when
    /// unset; env: GOOSE_SCRATCH_DIR; omitting it leaves the root filesystem
    /// untouched for `readOnlyRootFilesystem: true`)
    #[arg(help_heading = "Execution & Output", long, value_name = "DIR")]
    pub scratch_dir: Option<PathBuf>,
    /// Remote object-store operator spill root URI (e.g. `s3://bucket/_goose_spill`; env:
    /// GOOSE_REMOTE_SPILL_URI; enables tiered or diskless remote spill)
    #[arg(help_heading = "Execution & Output", long, value_name = "URI")]
    pub remote_spill_uri: Option<String>,
    #[command(flatten)]
    pub cache: ObjectCacheArgs,
    /// Coordinator HTTP(S) URL for worker registration (env: GOOSE_COORDINATOR_URL)
    #[arg(help_heading = "Network & Auth", long, value_name = "URL")]
    pub join: Option<String>,
    /// Permit worker stages to read/write host local filesystem paths (env:
    /// GOOSE_ALLOW_LOCAL_PATHS).
    #[arg(help_heading = "Network & Auth", long)]
    pub allow_local_paths: bool,
    /// Grant explicit read (`r:`) or read-write (`rw:`) access to a local path or remote URI
    /// prefix (repeatable, e.g. `--grant "r:s3://bucket/prefix/*"`; env: GOOSE_GRANTS).
    /// Maintain (`m:`) grants are parsed and remain write-denied until MAINTAIN privilege wiring.
    #[arg(help_heading = "Network & Auth", long = "grant", value_name = "GRANT")]
    pub grants: Vec<String>,
    /// Worker control-plane transport: direct (inbound TCP) or tunnel (outbound WebSocket, no
    /// inbound port required; env: GOOSE_WORKER_TRANSPORT)
    #[arg(help_heading = "Network & Auth", long, value_enum)]
    pub transport: Option<WorkerTransportArg>,
    /// Worker TCP listener (0.0.0.0:0 with cluster credentials, loopback for local unauthenticated
    /// use).
    #[arg(help_heading = "Network & Auth", long, value_name = "HOST:PORT")]
    pub direct_bind: Option<String>,
    /// Worker RPC address advertised to the cluster (defaults to the coordinator-facing address).
    #[arg(help_heading = "Network & Auth", long, value_name = "HOST:PORT")]
    pub advertise: Option<String>,
    /// Self-exit cleanly after being idle with 0 active stages for this duration (e.g. 30s, 5m, or
    /// integer seconds; env: GOOSE_IDLE_EXIT)
    #[arg(help_heading = "Execution & Output", long, value_name = "DURATION")]
    pub idle_exit: Option<DurationSecs>,
    /// Maximum duration to drain in-flight stages on SIGTERM (default: 25s; e.g. 30s, 5m, or
    /// integer seconds; env: GOOSE_DRAIN_TIMEOUT)
    #[arg(
        help_heading = "Execution & Output",
        long = "drain-timeout",
        alias = "drain-timeout-secs",
        value_name = "DURATION"
    )]
    pub drain_timeout: Option<DurationSecs>,
    /// Unique worker identifier
    #[arg(help_heading = "Worker Pool", long, value_name = "WORKER_ID")]
    pub id: Option<String>,
    /// Number of morsel driver threads on this worker (env: GOOSE_THREADS)
    #[arg(help_heading = "Execution & Output", long, value_name = "N")]
    pub threads: Option<usize>,
    /// Per-query execution memory limit (e.g. 1GiB; env: GOOSE_MEMORY_LIMIT)
    #[arg(help_heading = "Execution & Output", long, value_name = "SIZE")]
    pub memory_limit: Option<ByteSize>,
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

impl ServeArgs {
    pub fn effective_catalog(&self) -> Option<&str> {
        self.catalog_flag.as_deref().or(self.catalog.as_deref())
    }
}

impl std::fmt::Debug for ServeArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ServeArgs").finish_non_exhaustive()
    }
}

impl std::fmt::Debug for WorkerArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerArgs").finish_non_exhaustive()
    }
}
