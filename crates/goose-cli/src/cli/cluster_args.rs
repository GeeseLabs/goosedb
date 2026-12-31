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

//! Argument definitions for coordinator, worker, job, and flock commands.

use std::path::PathBuf;

use clap::Args;
use clap::Subcommand;
use clap::ValueEnum;
use serde::Deserialize;
use serde::Serialize;

use crate::cli::ConfigFiles;
use crate::cli::ConnectionArgs;
use crate::cli::ExecutionArgs;
use crate::cli::ObjectCacheArgs;
use crate::cli::OutputFormat;
use crate::cli::ShuffleCompressionArg;
use crate::cli::ShuffleModeArg;
use crate::cli::TableJsonFormat;
use crate::config::ByteSize;
use crate::config::DurationSecs;

/// Manage shared local Flocks (up, ls, status, down, profiles)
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
        format: Option<TableJsonFormat>,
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
        /// Scan size above which warm workers run a query (e.g. 64MiB; default 64MiB)
        #[arg(long, value_name = "SIZE")]
        scale_out_threshold: Option<ByteSize>,
        /// Require workers above this estimated scan size (e.g. 256MiB)
        #[arg(long, value_name = "SIZE")]
        max_local_scan: Option<ByteSize>,
        /// Accept PostgreSQL clients on this loopback port; the password is the Flock's reader
        /// token and 0 picks a free port
        #[arg(long, value_name = "PORT")]
        pg_port: Option<u16>,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<TableJsonFormat>,
    },
    /// List running local Flocks
    Ls {
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<TableJsonFormat>,
    },
    /// Show live coordinator and worker status for a local Flock
    Status {
        name: String,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<TableJsonFormat>,
    },
    /// Stop a running local Flock and clean up its scratch state
    Down {
        name: String,
        /// Output format (table or json)
        #[arg(long, value_enum)]
        format: Option<TableJsonFormat>,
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
        scale_out_threshold_bytes: Option<u64>,
        #[arg(long)]
        max_local_scan_bytes: Option<u64>,
        #[arg(long)]
        pg_port: Option<u16>,
    },
}

#[derive(Args)]
pub struct JobArgs {
    #[command(flatten)]
    pub remote: ConnectionArgs,
    /// Send the original coordinator ID. A replacement can serve durable job status and results.
    #[arg(long, global = true, value_name = "ID", help_heading = "Connection")]
    pub coordinator_id: Option<String>,
    /// Include full query plans and execution profiles in job output
    #[arg(short = 'v', long, global = true, help_heading = "Output")]
    pub verbose: bool,
    /// Enable agent mode: emit raw JSON output and structured JSON errors (env: GOOSE_AGENT_MODE)
    #[arg(
        long,
        global = true,
        conflicts_with = "no_agent",
        help_heading = "Output"
    )]
    pub agent: bool,
    /// Disable agent mode even when coding-agent environment variables are set
    #[arg(long, global = true, conflicts_with = "agent", help_heading = "Output")]
    pub no_agent: bool,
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
    #[command(alias = "list")]
    Ls {
        /// Output format: table or json (defaults to GOOSE_FORMAT, then [client].format in
        /// goose.toml, then table on a terminal and json when piped)
        #[arg(long, value_enum)]
        format: Option<TableJsonFormat>,
    },
    /// Inspect job metadata and status
    #[command(alias = "status")]
    Show {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
        /// Output format: table or json (defaults to GOOSE_FORMAT, then [client].format in
        /// goose.toml, then table on a terminal and json when piped)
        #[arg(long, value_enum)]
        format: Option<TableJsonFormat>,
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
    /// Wait for a job result and print it, page with --limit/--offset, or save to -o <PATH>
    Result {
        /// Job ID, <connection>:<job_id>, @last or @<tag>
        #[arg(value_parser = parse_job_reference, value_name = "REF")]
        reference: String,
        /// Output format (table, markdown, csv, tsv, json, jsonl)
        #[arg(long, value_enum)]
        format: Option<OutputFormat>,
        /// Maximum rows to return (enables bounded server-side result pagination)
        #[arg(long, value_name = "N")]
        limit: Option<usize>,
        /// Starting row offset for bounded server-side result pagination
        #[arg(long, value_name = "N")]
        offset: Option<usize>,
        /// Save the result to a local file (.goose, .parquet, .csv, .tsv, .json, .jsonl, .md)
        #[arg(short = 'o', long = "output", value_name = "PATH")]
        output: Option<PathBuf>,
        /// Display each row as a vertical key/value card (expanded view)
        #[arg(short = 'x', long)]
        expanded: bool,
        /// Render ASCII borders instead of Unicode box drawing for `--format table`
        #[arg(long)]
        ascii: bool,
    },
}

#[derive(Args)]
pub struct ServeArgs {
    /// Store query history in a private local directory (default: history/ under --scratch-dir).
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "DIR",
        hide_short_help = true
    )]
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
    /// Open the embedded Web Console in a browser after startup.
    #[arg(help_heading = "Network & Auth", long)]
    pub open: bool,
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
    /// Maintain (`m:`) grants allow reads plus physical maintenance (`OPTIMIZE`, compaction,
    /// snapshot expiration) but deny data writes.
    #[arg(
        help_heading = "Workspace & Data",
        long = "grant",
        value_name = "GRANT"
    )]
    pub grants: Vec<String>,
    /// Restrict API and SQL execution to read-only queries and disable client writes (env:
    /// GOOSE_READ_ONLY).
    #[arg(help_heading = "Network & Auth", long)]
    pub read_only: bool,
    /// Allow a specific CORS origin. Repeat the option or separate origins with commas.
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_delimiter = ',',
        hide_short_help = true
    )]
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
        help_heading = "Advanced Tuning",
        long = "default-timeout",
        alias = "default-timeout-secs",
        value_name = "DURATION",
        hide_short_help = true
    )]
    pub default_timeout: Option<DurationSecs>,
    /// Default estimated scan byte limit (e.g. 10GiB; env: GOOSE_DEFAULT_MAX_SCAN)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub default_max_scan: Option<ByteSize>,
    /// Max rows allowed when reusing an upstream materialized job result input (default: 1000000;
    /// env: GOOSE_MAX_INPUT_ROWS)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "ROWS",
        hide_short_help = true
    )]
    pub max_input_rows: Option<usize>,
    /// Max logical bytes allowed when reusing an upstream materialized job result input (default:
    /// 128MiB; env: GOOSE_MAX_INPUT_BYTES)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub max_input_bytes: Option<ByteSize>,
    /// Coordinator query result cache budget; 0 disables it (default: 64MiB, at most 1/16 of the
    /// memory limit; env: GOOSE_RESULT_CACHE_BYTES)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub result_cache_bytes: Option<ByteSize>,
    /// Maximum staged upload size (default 4 GiB with storage, otherwise the inline limit)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub max_upload_bytes: Option<ByteSize>,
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
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub scale_out_threshold: Option<ByteSize>,
    /// Require workers above this estimated scan size (env: GOOSE_MAX_LOCAL_SCAN)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "SIZE",
        hide_short_help = true
    )]
    pub max_local_scan: Option<ByteSize>,
    /// Distributed shuffle transfer strategy: auto (direct TCP when all workers expose direct
    /// TCP, object_store automatically for multi-worker tunnel pools), direct_tcp, or
    /// object_store (default: auto; env: GOOSE_SHUFFLE_MODE)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_enum,
        hide_short_help = true
    )]
    pub shuffle_mode: Option<ShuffleModeArg>,
    /// Inter-worker TCP shuffle wire compression policy: auto, always/on, or never/off
    /// (default: auto; env: GOOSE_SHUFFLE_COMPRESSION)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_enum,
        hide_short_help = true
    )]
    pub shuffle_compression: Option<ShuffleCompressionArg>,
    /// Remote object-store shuffle root URI (e.g. `s3://bucket/shuffle`; env: GOOSE_SHUFFLE_URI;
    /// required when object-store shuffle is used; use --scratch-dir for local node spill and
    /// cache)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "URI",
        hide_short_help = true
    )]
    pub shuffle_uri: Option<String>,
    /// Remote object-store operator spill root URI (e.g. `s3://bucket/_goose_spill`; env:
    /// GOOSE_REMOTE_SPILL_URI; enables tiered or diskless remote spill)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "URI",
        hide_short_help = true
    )]
    pub remote_spill_uri: Option<String>,
    /// Log a structured slow-query warning and increment `goose_slow_queries_total` for queries
    /// whose wall time meets or exceeds this threshold in milliseconds (env: GOOSE_SLOW_QUERY_MS)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "MS",
        hide_short_help = true
    )]
    pub slow_query_ms: Option<u64>,
    /// Maximum concurrent queries executing on this coordinator (defaults to hardware-adaptive
    /// `min(cpus * 2, mem_bytes / 512 MiB).max(1)`; env: GOOSE_MAX_CONCURRENT_JOBS)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "N",
        hide_short_help = true
    )]
    pub max_concurrent_jobs: Option<usize>,
    /// Maximum queued jobs waiting for an execution slot before returning HTTP 429 (defaults to
    /// `max(4, max_concurrent_jobs * 4)`; env: GOOSE_MAX_QUEUED_JOBS)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "N",
        hide_short_help = true
    )]
    pub max_queued_jobs: Option<usize>,
    /// Remote coordinator state root (GOOSE_STATE_URI).
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "REMOTE_URI",
        hide_short_help = true
    )]
    pub state_uri: Option<String>,
    /// Job and result storage (default auto, GOOSE_JOB_STORE_TIER).
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_parser = ["auto", "memory", "scratch", "object-store"],
        hide_short_help = true
    )]
    pub job_store_tier: Option<String>,
    /// Maximum duration to drain in-flight queries on SIGTERM/shutdown (default: 25s; e.g. 30s,
    /// 5m, or integer seconds; env: GOOSE_DRAIN_TIMEOUT)
    #[arg(
        help_heading = "Advanced Tuning",
        long = "drain-timeout",
        alias = "drain-timeout-secs",
        value_name = "DURATION",
        hide_short_help = true
    )]
    pub drain_timeout: Option<DurationSecs>,
    /// Self-exit cleanly with code 0 after being idle (0 active queries and jobs) for this
    /// duration (e.g. 30s, 5m, or integer seconds; env: GOOSE_IDLE_EXIT)
    #[arg(
        help_heading = "Advanced Tuning",
        long = "idle-exit",
        alias = "idle-exit-secs",
        value_name = "DURATION",
        hide_short_help = true
    )]
    pub idle_exit: Option<DurationSecs>,
    #[command(flatten)]
    pub common: ExecutionArgs,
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

#[derive(Copy, Clone, Debug, PartialEq, Eq, ValueEnum, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerTransportArg {
    /// Direct TCP listener for coordinator RPCs and peer-to-peer shuffle (default).
    Direct,
    /// Outbound WebSocket control channel to the coordinator with no inbound TCP port required.
    Tunnel,
}

#[derive(Debug, Default, Args)]
pub struct WorkerRemoteArgs {
    /// Remote coordinator target: http(s)://URL, flock://<name>, or [connection.<name>] (env:
    /// GOOSE_CONNECT)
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

impl WorkerRemoteArgs {
    pub(crate) fn to_connection_args(&self, files: &ConfigFiles) -> ConnectionArgs {
        ConnectionArgs {
            files: ConfigFiles {
                config: files.config.clone(),
                no_config: files.no_config,
            },
            connect: self.connect.clone(),
            token: self.token.clone(),
            token_file: self.token_file.clone(),
        }
    }
}

#[derive(Debug, Args)]
pub struct WorkerListArgs {
    #[command(flatten)]
    pub remote: WorkerRemoteArgs,
    /// Output format (table or json)
    #[arg(long, value_enum, default_value_t = TableJsonFormat::Table)]
    pub format: TableJsonFormat,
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
    #[arg(long, value_enum, default_value_t = TableJsonFormat::Table)]
    pub format: TableJsonFormat,
}

#[derive(Debug, Args)]
pub struct WorkerUndrainArgs {
    /// Worker identifier to restore to healthy state
    pub id: String,
    #[command(flatten)]
    pub remote: WorkerRemoteArgs,
    /// Output format (table or json)
    #[arg(long, value_enum, default_value_t = TableJsonFormat::Table)]
    pub format: TableJsonFormat,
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
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "URI",
        hide_short_help = true
    )]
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
    /// Maintain (`m:`) grants allow reads plus physical maintenance (`OPTIMIZE`, compaction,
    /// snapshot expiration) but deny data writes.
    #[arg(help_heading = "Network & Auth", long = "grant", value_name = "GRANT")]
    pub grants: Vec<String>,
    /// Worker control-plane transport: direct (inbound TCP) or tunnel (outbound WebSocket, no
    /// inbound port required; env: GOOSE_WORKER_TRANSPORT)
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_enum,
        hide_short_help = true
    )]
    pub transport: Option<WorkerTransportArg>,
    /// Worker TCP listener (0.0.0.0:0 with cluster credentials, loopback for local unauthenticated
    /// use).
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "HOST:PORT",
        hide_short_help = true
    )]
    pub direct_bind: Option<String>,
    /// Worker RPC address advertised to the cluster (defaults to the coordinator-facing address).
    #[arg(
        help_heading = "Advanced Tuning",
        long,
        value_name = "HOST:PORT",
        hide_short_help = true
    )]
    pub advertise: Option<String>,
    /// Self-exit cleanly after being idle with 0 active stages for this duration (e.g. 30s, 5m, or
    /// integer seconds; env: GOOSE_IDLE_EXIT)
    #[arg(
        help_heading = "Advanced Tuning",
        long = "idle-exit",
        alias = "idle-exit-secs",
        value_name = "DURATION",
        hide_short_help = true
    )]
    pub idle_exit: Option<DurationSecs>,
    /// Maximum duration to drain in-flight stages on SIGTERM (default: 25s; e.g. 30s, 5m, or
    /// integer seconds; env: GOOSE_DRAIN_TIMEOUT)
    #[arg(
        help_heading = "Advanced Tuning",
        long = "drain-timeout",
        alias = "drain-timeout-secs",
        value_name = "DURATION",
        hide_short_help = true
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

impl std::fmt::Debug for WorkerArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerArgs").finish_non_exhaustive()
    }
}
