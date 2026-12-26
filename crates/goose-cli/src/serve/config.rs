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

//! Coordinator configuration resolution and startup-only setting diffing for live reload.

use std::path::PathBuf;
use std::time::Duration;

use goose_control::ClusterTokens;
use goose_io::workspace::WorkspaceSpec;

use super::auth::cluster_tokens;
use crate::cli::ServeArgs;
use crate::cli::ShuffleCompressionArg;
use crate::cli::ShuffleModeArg;
use crate::config;
use crate::config::ByteSize;
use crate::config::ServerConfigFile;
use crate::error::CliError;
use crate::platform::resolve_default_timeout;
use crate::platform::resolve_drain_timeout;
use crate::platform::resolve_idle_exit;
use crate::platform::resolve_memory_limit_bytes;
use crate::platform::resolve_node_cache_settings;
use crate::platform::resolve_optional_threads;
use crate::platform::resolve_scratch_dir;
use crate::platform::resolve_size;
use crate::platform::resolve_string;
use crate::platform::resolve_usize;

pub struct ResolvedServeConfig {
    pub(super) allow_local_paths: bool,
    pub grants: Vec<goose_io::policy::LocationGrant>,
    pub(super) read_only: bool,
    pub(super) cors_allow_origins: Vec<String>,
    pub(super) warehouse: Option<String>,
    pub http_addr: String,
    pub pg_port: Option<u16>,
    pub(super) scratch_dir: Option<PathBuf>,
    pub(super) auto_compact: bool,
    pub(super) shuffle_mode: ShuffleModeArg,
    pub(super) shuffle_compression: ShuffleCompressionArg,
    pub(super) shuffle_uri: Option<String>,
    pub remote_spill_uri: Option<String>,
    pub slow_query_ms: Option<u64>,
    pub max_concurrent_jobs: Option<usize>,
    pub max_queued_jobs: Option<usize>,
    pub state_uri: Option<String>,
    pub job_store_tier: goose_control::JobStoreTier,
    pub(super) default_timeout_ms: Option<u64>,
    pub(super) default_max_scan_bytes: Option<u64>,
    pub(super) max_cell_input_rows: Option<usize>,
    pub(super) max_cell_input_bytes: Option<usize>,
    pub(super) notebooks_dir: Option<PathBuf>,
    pub(super) drain_timeout: Duration,
    pub idle_exit: Option<Duration>,
    pub bearer: Option<String>,
    pub(super) cluster_tokens: ClusterTokens,
    pub(super) access_policy: Option<goose_control::CatalogAccessPolicy>,
    pub common_threads: Option<usize>,
    pub memory_limit_bytes: Option<usize>,
    pub result_cache: goose_control::ResultCacheConfig,
    pub(super) cache: goose_io::caching::CacheSettings,
    pub pool: goose_control::PoolConfig,
}

fn parse_cors_origins(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<Vec<String>, CliError> {
    let origins = if !args.cors_allow_origin.is_empty() {
        args.cors_allow_origin.clone()
    } else if let Some(value) = config::non_empty_env("GOOSE_CORS_ALLOW_ORIGIN") {
        value.split(',').map(str::to_owned).collect()
    } else {
        file.server.cors_allow_origins.clone()
    };
    let policy = goose_io::HttpUrlPolicy::default();
    origins
        .into_iter()
        .map(|raw| {
            let origin = raw.trim();
            let parsed = policy.validate_http_url(origin).map_err(|_| {
                CliError::invalid_arg(
                    "Each CORS origin must be a specific HTTP(S) origin; wildcard is rejected",
                )
            })?;
            if parsed.origin().ascii_serialization() != origin {
                exn::bail!(CliError::invalid_arg(
                    "A CORS origin must contain only a scheme, host and optional port",
                ));
            }
            Ok(origin.to_owned())
        })
        .collect()
}

fn resolve_pool_config(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<goose_control::PoolConfig, CliError> {
    let mut pool = goose_control::PoolConfig {
        auto_slots_per_worker: true,
        ..Default::default()
    };
    if let Some(sz) = resolve_size(
        args.scale_out_threshold,
        "GOOSE_SCALE_OUT_THRESHOLD",
        file.pool.scale_out_threshold,
    )? {
        pool.scale_out_threshold_bytes = sz.as_u64();
    }
    pool.max_local_scan_bytes = resolve_size(
        args.max_local_scan,
        "GOOSE_MAX_LOCAL_SCAN",
        file.pool.max_local_scan,
    )?
    .map(|size| size.as_u64());
    pool.validate().map_err(CliError::from_control)?;
    Ok(pool)
}

pub fn resolve_serve_config(
    args: &ServeArgs,
    file: &ServerConfigFile,
) -> exn::Result<ResolvedServeConfig, CliError> {
    let allow_local_paths = config::resolve_allow_local_paths(
        args.allow_local_paths,
        file.server.allow_local_paths.unwrap_or(false),
    )?;
    let grants = config::resolve_grants(&args.grants, &file.server.grants)?;
    let read_only = config::resolve_bool_env(
        args.read_only,
        "GOOSE_READ_ONLY",
        file.server.read_only.unwrap_or(false),
    )?;
    let cors_allow_origins = parse_cors_origins(args, file)?;
    let warehouse = resolve_string(
        args.effective_catalog(),
        "GOOSE_CATALOG",
        file.server.catalog.as_deref(),
    );
    let http_addr = resolve_string(
        args.http.as_deref(),
        "GOOSE_HTTP_ADDR",
        file.server.http.as_deref(),
    )
    .unwrap_or_else(|| "127.0.0.1:8080".into());
    let pg_port = resolve_usize(
        args.pg_port.map(usize::from),
        "GOOSE_PG_PORT",
        file.server.pg_port.map(usize::from),
    )?
    .map(|port| {
        u16::try_from(port)
            .map_err(|_| CliError::invalid_arg("The PostgreSQL port must be at most 65535"))
    })
    .transpose()?;
    let scratch_dir = resolve_scratch_dir(
        args.common.scratch_dir.as_deref(),
        file.server.scratch_dir.as_deref(),
    );

    let state_uri = resolve_string(
        args.state_uri.as_deref(),
        "GOOSE_STATE_URI",
        file.server.state_uri.as_deref(),
    );
    let tier = resolve_string(
        args.job_store_tier.as_deref(),
        "GOOSE_JOB_STORE_TIER",
        file.server.job_store_tier.as_deref(),
    );
    let job_store_tier = goose_control::JobStoreTier::resolve(
        tier.as_deref().unwrap_or("auto"),
        scratch_dir.as_deref(),
        state_uri.as_deref(),
    )
    .map_err(CliError::invalid_arg)?;

    let auto_compact = args.auto_compact || file.server.auto_compact.unwrap_or(false);
    let shuffle_mode = if let Some(value) = args.shuffle_mode {
        value
    } else if let Some(raw) = config::non_empty_env("GOOSE_SHUFFLE_MODE") {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => ShuffleModeArg::Auto,
            "direct_tcp" | "direct-tcp" => ShuffleModeArg::DirectTcp,
            "object_store" | "object-store" => ShuffleModeArg::ObjectStore,
            other => {
                exn::bail!(CliError::invalid_arg(format!(
                    "Invalid GOOSE_SHUFFLE_MODE '{other}' (expected auto, direct_tcp, or object_store)"
                )));
            }
        }
    } else {
        file.server.shuffle_mode.unwrap_or(ShuffleModeArg::Auto)
    };
    let shuffle_compression = if let Some(value) = args.shuffle_compression {
        value
    } else if let Some(raw) = config::non_empty_env("GOOSE_SHUFFLE_COMPRESSION") {
        parse_shuffle_compression_env(&raw)?
    } else {
        file.server
            .shuffle_compression
            .unwrap_or(ShuffleCompressionArg::Auto)
    };
    let shuffle_uri = args
        .shuffle_uri
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_SHUFFLE_URI"))
        .or_else(|| file.server.shuffle_uri.clone());
    if let Some(uri) = shuffle_uri.as_deref()
        && !goose_io::is_remote_uri(uri)
    {
        exn::bail!(CliError::invalid_arg(
            "--shuffle-uri must be a remote object-store URI (for example s3://bucket/_goose_shuffle); use --scratch-dir for local node spill and cache"
        ));
    }
    let remote_spill_uri = args
        .remote_spill_uri
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_REMOTE_SPILL_URI"))
        .or_else(|| file.server.remote_spill_uri.clone());
    if let Some(uri) = remote_spill_uri.as_deref()
        && !goose_io::is_remote_uri(uri)
    {
        exn::bail!(CliError::invalid_arg(
            "--remote-spill-uri must be a remote object-store URI (for example s3://bucket/_goose_spill); use --scratch-dir for local node spill"
        ));
    }
    let slow_query_ms = resolve_usize(
        args.slow_query_ms
            .map(|ms| usize::try_from(ms).unwrap_or(usize::MAX)),
        "GOOSE_SLOW_QUERY_MS",
        file.server
            .slow_query_ms
            .map(|ms| usize::try_from(ms).unwrap_or(usize::MAX)),
    )?
    .map(|ms| ms as u64);
    let max_concurrent_jobs = resolve_usize(
        args.max_concurrent_jobs,
        "GOOSE_MAX_CONCURRENT_JOBS",
        file.server.max_concurrent_jobs,
    )?;
    if max_concurrent_jobs == Some(0) {
        exn::bail!(CliError::invalid_arg(
            "max-concurrent-jobs must be greater than zero"
        ));
    }
    let max_queued_jobs = resolve_usize(
        args.max_queued_jobs,
        "GOOSE_MAX_QUEUED_JOBS",
        file.server.max_queued_jobs,
    )?;

    let default_timeout_ms =
        resolve_default_timeout(args.default_timeout, file.server.default_timeout)?
            .map(|duration| {
                duration
                    .checked_millis()
                    .ok_or_else(|| CliError::invalid_arg("Default timeout too large"))
            })
            .transpose()?;
    let default_max_scan_bytes = resolve_size(
        args.default_max_scan,
        "GOOSE_DEFAULT_MAX_SCAN",
        file.server.default_max_scan,
    )?
    .map(ByteSize::as_u64);
    let max_cell_input_rows = resolve_usize(
        args.max_cell_input_rows,
        "GOOSE_MAX_CELL_INPUT_ROWS",
        file.server.max_cell_input_rows,
    )?;
    if max_cell_input_rows == Some(0) {
        exn::bail!(CliError::invalid_arg(
            "max-cell-input-rows must be greater than zero"
        ));
    }
    let max_cell_input_bytes = resolve_size(
        args.max_cell_input_bytes,
        "GOOSE_MAX_CELL_INPUT_BYTES",
        file.server.max_cell_input,
    )?
    .map(|b| usize::try_from(b.as_u64()).unwrap_or(usize::MAX));
    if max_cell_input_bytes == Some(0) {
        exn::bail!(CliError::invalid_arg(
            "max-cell-input-bytes must be greater than zero"
        ));
    }
    let notebooks_dir = args
        .notebooks_dir
        .clone()
        .or_else(|| config::non_empty_env("GOOSE_NOTEBOOKS_DIR").map(PathBuf::from))
        .or_else(|| file.server.notebooks_dir.clone());

    let drain_timeout = resolve_drain_timeout(args.drain_timeout, file.server.drain_timeout)?;
    let idle_exit = resolve_idle_exit(args.idle_exit, file.server.idle_exit)?;
    let bearer = config::resolve_bearer_credential(
        args.token.as_deref(),
        args.token_file.as_deref(),
        || file.auth_credential(),
    )?;

    let common_threads = resolve_optional_threads(args.common.threads, file.execution.threads)?;
    let pool = resolve_pool_config(args, file)?;
    // Coordinator local execution uses its own memory envelope rather than dividing by
    // remote workers' slot concurrency.
    let memory_limit_bytes =
        resolve_memory_limit_bytes(args.common.memory_limit, file.execution.memory_limit, 1)?;
    let result_cache = goose_control::ResultCacheConfig::for_server(
        resolve_size(
            args.result_cache_bytes,
            "GOOSE_RESULT_CACHE_BYTES",
            file.server.result_cache_bytes,
        )?
        .map(ByteSize::as_usize)
        .transpose()?,
        memory_limit_bytes,
    );
    let cache = resolve_node_cache_settings(&args.cache, &file.cache, scratch_dir.as_deref())?;

    Ok(ResolvedServeConfig {
        allow_local_paths,
        grants,
        read_only,
        cors_allow_origins,
        warehouse,
        http_addr,
        pg_port,
        scratch_dir,
        auto_compact,
        shuffle_mode,
        shuffle_compression,
        shuffle_uri,
        remote_spill_uri,
        slow_query_ms,
        max_concurrent_jobs,
        max_queued_jobs,
        state_uri,
        job_store_tier,
        default_timeout_ms,
        default_max_scan_bytes,
        max_cell_input_rows,
        max_cell_input_bytes,
        notebooks_dir,
        drain_timeout,
        idle_exit,
        cluster_tokens: cluster_tokens(args, &file.auth)?,
        access_policy: config::load_access_policy(&file.access)?,
        bearer,
        common_threads,
        memory_limit_bytes,
        result_cache,
        cache,
        pool,
    })
}

pub fn parse_shuffle_compression_env(raw: &str) -> exn::Result<ShuffleCompressionArg, CliError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "auto" => Ok(ShuffleCompressionArg::Auto),
        "always" | "on" | "true" | "1" => Ok(ShuffleCompressionArg::Always),
        "never" | "off" | "false" | "0" => Ok(ShuffleCompressionArg::Never),
        other => exn::bail!(CliError::invalid_arg(format!(
            "Invalid GOOSE_SHUFFLE_COMPRESSION={other:?}; expected auto, always/on, or never/off"
        ))),
    }
}

#[derive(Clone, PartialEq)]
pub(super) struct StartupServeSnapshot {
    http_addr: String,
    pg_port: Option<u16>,
    pub(super) read_only: bool,
    allow_local_paths: bool,
    grants: Vec<goose_io::policy::LocationGrant>,
    cors_allow_origins: Vec<String>,
    warehouse: Option<String>,
    scratch_dir: Option<PathBuf>,
    auto_compact: bool,
    shuffle_mode: ShuffleModeArg,
    shuffle_compression: ShuffleCompressionArg,
    shuffle_uri: Option<String>,
    remote_spill_uri: Option<String>,
    slow_query_ms: Option<u64>,
    max_concurrent_jobs: Option<usize>,
    max_queued_jobs: Option<usize>,
    state_uri: Option<String>,
    job_store_tier: goose_control::JobStoreTier,
    default_timeout_ms: Option<u64>,
    default_max_scan_bytes: Option<u64>,
    effective_max_cell_input_rows: usize,
    effective_max_cell_input_bytes: usize,
    notebooks_dir: Option<PathBuf>,
    drain_timeout: Duration,
    idle_exit: Option<Duration>,
    threads: Option<usize>,
    memory_limit_bytes: Option<usize>,
    result_cache: goose_control::ResultCacheConfig,
    cache_dir: Option<PathBuf>,
    cache_disk_bytes: u64,
    cache_memory_bytes: usize,
    scale_out_threshold_bytes: u64,
    max_local_scan_bytes: Option<u64>,
}

impl StartupServeSnapshot {
    pub(super) fn from_resolved(resolved: &ResolvedServeConfig, spec: &WorkspaceSpec) -> Self {
        Self {
            http_addr: resolved.http_addr.clone(),
            pg_port: resolved.pg_port,
            read_only: resolved.read_only,
            allow_local_paths: resolved.allow_local_paths,
            grants: resolved.grants.clone(),
            cors_allow_origins: resolved.cors_allow_origins.clone(),
            warehouse: resolved.warehouse.clone(),
            scratch_dir: resolved.scratch_dir.clone(),
            auto_compact: resolved.auto_compact,
            shuffle_mode: resolved.shuffle_mode,
            shuffle_compression: resolved.shuffle_compression,
            shuffle_uri: resolved.shuffle_uri.clone(),
            remote_spill_uri: resolved.remote_spill_uri.clone(),
            slow_query_ms: resolved.slow_query_ms,
            max_concurrent_jobs: resolved.max_concurrent_jobs,
            max_queued_jobs: resolved.max_queued_jobs,
            state_uri: resolved.state_uri.clone(),
            job_store_tier: resolved.job_store_tier,
            default_timeout_ms: resolved.default_timeout_ms,
            default_max_scan_bytes: resolved.default_max_scan_bytes,
            effective_max_cell_input_rows: resolved
                .max_cell_input_rows
                .or(spec.limits.max_cell_input_rows)
                .unwrap_or(goose_control::DEFAULT_MAX_INPUT_ROWS),
            effective_max_cell_input_bytes: resolved
                .max_cell_input_bytes
                .or(spec.limits.max_cell_input_bytes)
                .unwrap_or(goose_control::DEFAULT_MAX_INPUT_BYTES),
            notebooks_dir: resolved.notebooks_dir.clone(),
            drain_timeout: resolved.drain_timeout,
            idle_exit: resolved.idle_exit,
            threads: resolved.common_threads,
            memory_limit_bytes: resolved.memory_limit_bytes,
            result_cache: resolved.result_cache.clone(),
            cache_dir: resolved.cache.cache_dir.clone(),
            cache_disk_bytes: resolved.cache.cache_disk_bytes,
            cache_memory_bytes: resolved.cache.cache_memory_bytes,
            scale_out_threshold_bytes: resolved.pool.scale_out_threshold_bytes,
            max_local_scan_bytes: resolved.pool.max_local_scan_bytes,
        }
    }

    pub(super) fn diff(&self, next: &Self) -> Vec<String> {
        let mut changed = Vec::new();
        macro_rules! check {
            ($field:ident, $name:literal) => {
                if self.$field != next.$field {
                    changed.push($name.into());
                }
            };
        }
        check!(http_addr, "server.http");
        check!(pg_port, "server.pg_port");
        check!(read_only, "server.read_only");
        check!(allow_local_paths, "server.allow_local_paths");
        check!(grants, "server.grants");
        check!(cors_allow_origins, "server.cors_allow_origins");
        check!(warehouse, "server.catalog");
        check!(scratch_dir, "server.scratch_dir");
        check!(auto_compact, "server.auto_compact");
        check!(shuffle_mode, "server.shuffle_mode");
        check!(shuffle_compression, "server.shuffle_compression");
        check!(shuffle_uri, "server.shuffle_uri");
        check!(remote_spill_uri, "server.remote_spill_uri");
        check!(slow_query_ms, "server.slow_query_ms");
        check!(max_concurrent_jobs, "server.max_concurrent_jobs");
        check!(max_queued_jobs, "server.max_queued_jobs");
        check!(state_uri, "server.state_uri");
        check!(job_store_tier, "server.job_store_tier");
        check!(default_timeout_ms, "server.default_timeout");
        check!(default_max_scan_bytes, "server.default_max_scan");
        check!(effective_max_cell_input_rows, "limits.max_cell_input_rows");
        check!(effective_max_cell_input_bytes, "limits.max_cell_input");
        check!(notebooks_dir, "server.notebooks_dir");
        check!(drain_timeout, "server.drain_timeout");
        check!(idle_exit, "server.idle_exit");
        check!(threads, "execution.threads");
        check!(memory_limit_bytes, "execution.memory_limit");
        check!(result_cache, "server.result_cache_bytes");
        check!(cache_dir, "cache.cache_dir");
        check!(cache_disk_bytes, "cache.cache_disk");
        check!(cache_memory_bytes, "cache.cache_memory");
        check!(scale_out_threshold_bytes, "pool.scale_out_threshold");
        check!(max_local_scan_bytes, "pool.max_local_scan");
        changed
    }
}
