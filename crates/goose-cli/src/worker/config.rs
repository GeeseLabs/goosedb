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

//! Worker configuration resolution, identity derivation, and storage location confinement.

use std::path::PathBuf;
use std::time::Duration;

use crate::cli::WorkerArgs;
use crate::config;
use crate::config::ServerConfigFile;
use crate::error::CliError;
use crate::platform::derive_memory_envelope;
use crate::platform::resolve_drain_timeout;
use crate::platform::resolve_idle_exit;
use crate::platform::resolve_node_cache_settings;
use crate::platform::resolve_scratch_dir;
use crate::platform::resolve_size;
use crate::platform::resolve_threads;

pub struct ResolvedWorkerConfig {
    pub(crate) scratch_dir: Option<PathBuf>,
    pub remote_spill_uri: Option<String>,
    pub(crate) cache: goose_io::caching::CacheSettings,
    pub threads: usize,
    pub memory_limit_bytes: Option<usize>,
    pub shuffle_inbox_limit_bytes: Option<usize>,
    pub(crate) shuffle_force_spill: bool,
    pub idle_exit: Option<Duration>,
    pub(crate) drain_timeout: Duration,
    pub allow_local_paths: bool,
    pub grants: Vec<goose_io::policy::LocationGrant>,
}

pub fn worker_location_policy(resolved: &ResolvedWorkerConfig) -> goose_io::LocationPolicy {
    let mut policy = if resolved.allow_local_paths {
        goose_io::LocationPolicy::default()
            .with_http(goose_io::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback)
    } else {
        goose_io::LocationPolicy::confined(Vec::new())
    };
    if let Some(scratch) = resolved.scratch_dir.as_ref() {
        policy = policy.with_denied_local_roots(vec![scratch.clone()]);
    }
    if let Some(remote_spill) = resolved.remote_spill_uri.as_deref() {
        policy = policy.with_denied_remote_prefixes(vec![remote_spill.to_owned()]);
    }
    if !resolved.grants.is_empty() {
        policy = policy.with_grants(resolved.grants.clone());
    }
    policy
}

fn sanitize_worker_host(raw: &str) -> Option<String> {
    let mut out = String::with_capacity(raw.len());
    let mut prev_sep = false;
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.') {
            if ch == '-' && prev_sep {
                continue;
            }
            out.push(ch);
            prev_sep = ch == '-';
        } else if !prev_sep && !out.is_empty() {
            out.push('-');
            prev_sep = true;
        }
    }
    let trimmed = out.trim_matches(['-', '.']);
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

pub fn resolve_worker_id(ctx: &goose_ir::GlobalContext, explicit_id: Option<&str>) -> String {
    resolve_worker_id_with(ctx, explicit_id, os_hostname(ctx).as_deref())
}

pub fn resolve_worker_id_with(
    ctx: &goose_ir::GlobalContext,
    explicit_id: Option<&str>,
    os_host: Option<&str>,
) -> String {
    if let Some(id) = explicit_id.map(str::trim).filter(|s| !s.is_empty()) {
        return id.to_owned();
    }
    let host = config::non_empty_env_in(ctx, "HOSTNAME")
        .as_deref()
        .and_then(sanitize_worker_host)
        .or_else(|| os_host.and_then(sanitize_worker_host))
        .unwrap_or_else(|| "worker".to_owned());
    let suffix = ctx.entropy_u64(goose_ir::runtime::EntropyDomain::Ids) as u32;
    format!("{host}-{}-{suffix:08x}", std::process::id())
}

#[cfg(unix)]
fn os_hostname(_ctx: &goose_ir::GlobalContext) -> Option<String> {
    let mut buf = [0u8; 256];
    // SAFETY: `buf` is a writable stack buffer of length `buf.len()`, and we explicitly
    // bound the slice at the first NUL byte or `buf.len()`.
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if rc == 0 {
        let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
        if let Ok(raw) = std::str::from_utf8(&buf[..end]) {
            let trimmed = raw.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }
    }
    #[cfg(target_os = "linux")]
    if let Ok(raw) = std::fs::read_to_string("/proc/sys/kernel/hostname") {
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_owned());
        }
    }
    None
}

#[cfg(not(unix))]
fn os_hostname(ctx: &goose_ir::GlobalContext) -> Option<String> {
    config::non_empty_env_in(ctx, "COMPUTERNAME").map(|s| s.trim().to_owned())
}

pub fn resolve_worker_config(
    ctx: &goose_ir::GlobalContext,
    args: &WorkerArgs,
    file: &ServerConfigFile,
) -> exn::Result<ResolvedWorkerConfig, CliError> {
    let scratch_dir = resolve_scratch_dir(
        ctx,
        args.scratch_dir.as_deref(),
        file.execution.scratch_dir.as_deref(),
    );
    let remote_spill_uri = args
        .remote_spill_uri
        .clone()
        .or_else(|| config::non_empty_env_in(ctx, "GOOSE_REMOTE_SPILL_URI"))
        .or_else(|| file.server.remote_spill_uri.clone());
    if let Some(uri) = remote_spill_uri.as_deref()
        && !goose_io::is_remote_uri(uri)
    {
        exn::bail!(CliError::invalid_arg(
            "--remote-spill-uri must be a remote object-store URI (for example s3://bucket/_goose_spill); use --scratch-dir for local node spill"
        ));
    }
    let cache =
        resolve_node_cache_settings(ctx, &args.cache, &file.execution, scratch_dir.as_deref())?;
    let threads = resolve_threads(ctx, args.threads, file.execution.threads)?;
    // Keep per-stage memory_limit_bytes explicit-only so worker_capacity() stays at full
    // transport concurrency by default while WorkerNode's shared root pool enforces 80% of
    // usable host/cgroup capacity via worker_memory_budget().
    let memory_limit_bytes = resolve_size(
        ctx,
        args.memory_limit,
        "GOOSE_MEMORY_LIMIT",
        file.execution.memory_limit,
    )?
    .map(crate::config::ByteSize::as_usize)
    .transpose()?;
    // Bound worker shuffle retention by both the host/container memory envelope (15% of
    // physical or cgroup capacity) and the per-worker `--memory-limit` so neither a single
    // node nor multiple workers sharing one larger host can oversubscribe memory.
    let host_inbox_limit = ctx
        .memory_capacity_bytes()
        .map(|b| derive_memory_envelope(b).1);
    let shuffle_inbox_limit_bytes = match (host_inbox_limit, memory_limit_bytes) {
        (Some(host), Some(limit)) => Some(host.min(limit)),
        (Some(host), None) => Some(host),
        (None, Some(limit)) => Some(limit),
        (None, None) => None,
    };
    let shuffle_force_spill = config::parse_bool_env(ctx, "GOOSE_SHUFFLE_FORCE_SPILL", true, "")
        .ok()
        .flatten()
        .unwrap_or(false);
    let idle_exit = resolve_idle_exit(ctx, args.idle_exit, file.server.idle_exit)?;
    let drain_timeout = resolve_drain_timeout(ctx, args.drain_timeout, file.server.drain_timeout)?;
    let allow_local_paths = config::resolve_allow_local_paths(
        ctx,
        args.allow_local_paths,
        file.server.allow_local_paths.unwrap_or(false),
    )?;
    let grants = config::resolve_grants(ctx, &args.grants, &file.server.grants)?;

    Ok(ResolvedWorkerConfig {
        scratch_dir,
        remote_spill_uri,
        cache,
        threads,
        memory_limit_bytes,
        shuffle_inbox_limit_bytes,
        shuffle_force_spill,
        idle_exit,
        drain_timeout,
        allow_local_paths,
        grants,
    })
}
