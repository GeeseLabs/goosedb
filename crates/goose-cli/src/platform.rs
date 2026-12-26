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

use std::fs;
use std::io;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use crate::cli::ObjectCacheArgs;
use crate::config;
use crate::config::ByteSize;
use crate::config::DurationSecs;
use crate::error::CliError;

pub(crate) struct ShutdownSignal {
    #[cfg(unix)]
    sigterm: Option<tokio::signal::unix::Signal>,
}

impl ShutdownSignal {
    /// Register the process shutdown signal handler before announcing readiness.
    pub(crate) fn install() -> Self {
        #[cfg(unix)]
        let sigterm =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        Self {
            #[cfg(unix)]
            sigterm,
        }
    }

    pub(crate) async fn wait(self) {
        #[cfg(unix)]
        {
            let mut sigterm = self.sigterm;
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = async {
                    if let Some(ref mut s) = sigterm {
                        let _ = s.recv().await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

/// Keep running when the shell exits or an operator signals every `goose` process to reload:
/// the default action for SIGHUP kills the process without a drain. Dropping the returned
/// listener does not restore the default action.
#[cfg(unix)]
pub(crate) fn ignore_hangup() {
    let _ = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup());
}
#[cfg(not(unix))]
pub(crate) fn ignore_hangup() {}

pub(crate) fn default_threads() -> usize {
    goose_ir::GlobalContext::current().available_parallelism()
}

pub(crate) fn resolve_threads(
    cli: Option<usize>,
    toml: Option<usize>,
) -> exn::Result<usize, CliError> {
    resolve_optional_threads(cli, toml).map(|n| n.unwrap_or_else(default_threads))
}

pub(crate) fn resolve_optional_threads(
    cli: Option<usize>,
    toml: Option<usize>,
) -> exn::Result<Option<usize>, CliError> {
    Ok(resolve_usize(cli, "GOOSE_THREADS", toml)?.map(|n| n.max(1)))
}

pub(crate) fn detect_memory_capacity_bytes() -> Option<usize> {
    goose_ir::GlobalContext::current().memory_capacity_bytes()
}

pub fn derive_memory_envelope(bytes: usize) -> (usize, usize) {
    let fraction = |pct| bytes / 100 * pct + bytes % 100 * pct / 100;
    (fraction(80), fraction(15))
}

pub fn resolve_memory_limit_bytes(
    cli: Option<ByteSize>,
    toml: Option<ByteSize>,
    concurrent_slots: usize,
) -> exn::Result<Option<usize>, CliError> {
    Ok(resolve_size(cli, "GOOSE_MEMORY_LIMIT", toml)?
        .map(ByteSize::as_usize)
        .transpose()?
        .or_else(|| {
            detect_memory_capacity_bytes()
                .map(|b| derive_memory_envelope(b).0 / concurrent_slots.max(1))
        }))
}

pub(crate) fn resolve_scratch_dir(cli: Option<&Path>, toml: Option<&Path>) -> Option<PathBuf> {
    cli.map(Path::to_path_buf)
        .or_else(|| config::non_empty_env("GOOSE_SCRATCH_DIR").map(PathBuf::from))
        .or_else(|| toml.map(Path::to_path_buf))
}

fn resolve_with<T>(
    cli: Option<T>,
    env_key: &str,
    toml: Option<T>,
    parse: fn(&str) -> exn::Result<Option<T>, CliError>,
) -> exn::Result<Option<T>, CliError> {
    if let Some(v) = cli {
        return Ok(Some(v));
    }
    Ok(parse(env_key)?.or(toml))
}

pub(crate) fn resolve_usize(
    cli: Option<usize>,
    env_key: &str,
    toml: Option<usize>,
) -> exn::Result<Option<usize>, CliError> {
    resolve_with(cli, env_key, toml, config::parse_env_usize)
}

pub(crate) fn resolve_size(
    cli: Option<ByteSize>,
    env_key: &str,
    toml: Option<ByteSize>,
) -> exn::Result<Option<ByteSize>, CliError> {
    resolve_with(cli, env_key, toml, config::parse_env_size)
}

pub(crate) fn resolve_duration_secs(
    cli: Option<DurationSecs>,
    env_key: &str,
    toml: Option<DurationSecs>,
) -> exn::Result<Option<DurationSecs>, CliError> {
    resolve_with(cli, env_key, toml, config::parse_env_duration_secs)
}

fn resolve_duration_secs_with_alias(
    cli: Option<DurationSecs>,
    primary_env: &str,
    legacy_env: &str,
    toml: Option<DurationSecs>,
) -> exn::Result<Option<DurationSecs>, CliError> {
    if let Some(v) = cli {
        return Ok(Some(v));
    }
    if let Some(v) = config::parse_env_duration_secs(primary_env)? {
        return Ok(Some(v));
    }
    resolve_duration_secs(None, legacy_env, toml)
}

pub(crate) fn resolve_default_timeout(
    cli: Option<DurationSecs>,
    toml: Option<DurationSecs>,
) -> exn::Result<Option<DurationSecs>, CliError> {
    resolve_duration_secs_with_alias(
        cli,
        "GOOSE_DEFAULT_TIMEOUT",
        "GOOSE_DEFAULT_TIMEOUT_SECS",
        toml,
    )
}

pub(crate) fn resolve_drain_timeout(
    cli: Option<DurationSecs>,
    toml: Option<DurationSecs>,
) -> exn::Result<std::time::Duration, CliError> {
    Ok(resolve_duration_secs_with_alias(
        cli,
        "GOOSE_DRAIN_TIMEOUT",
        "GOOSE_DRAIN_TIMEOUT_SECS",
        toml,
    )?
    .map(DurationSecs::as_duration)
    .unwrap_or_else(|| std::time::Duration::from_secs(25)))
}

pub(crate) fn resolve_idle_exit(
    cli: Option<DurationSecs>,
    toml: Option<DurationSecs>,
) -> exn::Result<Option<std::time::Duration>, CliError> {
    Ok(
        resolve_duration_secs_with_alias(cli, "GOOSE_IDLE_EXIT", "GOOSE_IDLE_EXIT_SECS", toml)?
            .map(DurationSecs::as_duration),
    )
}

pub(crate) fn resolve_string(
    cli: Option<&str>,
    env_key: &str,
    toml: Option<&str>,
) -> Option<String> {
    cli.map(str::to_owned)
        .or_else(|| config::non_empty_env(env_key))
        .or_else(|| toml.map(str::to_owned))
}

pub(crate) fn resolve_path(
    cli: Option<&Path>,
    env_key: &str,
    toml: Option<&Path>,
) -> Option<PathBuf> {
    cli.map(Path::to_path_buf)
        .or_else(|| config::non_empty_env(env_key).map(PathBuf::from))
        .or_else(|| toml.map(Path::to_path_buf))
}

/// `--cache-dir auto` looks for instance storage instead of naming a directory.
const AUTO_CACHE_DIR: &str = "auto";

/// Resolves the object cache in this order:
/// 1. A disk budget of zero disables it, whatever directory is configured.
/// 2. An explicit cache directory wins. `auto` stands for detected instance storage.
/// 3. A scratch directory provides `<scratch>/cache`.
pub fn resolve_cache_settings(
    cli: &ObjectCacheArgs,
    toml: &config::CacheSection,
    scratch_dir: Option<&Path>,
) -> exn::Result<goose_io::caching::CacheSettings, CliError> {
    let mut settings = goose_io::caching::CacheSettings::default();
    if let Some(sz) = resolve_size(cli.cache_disk, "GOOSE_CACHE_DISK", toml.cache_disk)? {
        settings.cache_disk_bytes = sz.as_u64();
    }
    if let Some(sz) = resolve_size(cli.cache_memory, "GOOSE_CACHE_MEMORY", toml.cache_memory)? {
        settings.set_memory_budget(sz.as_usize()?);
    }
    if settings.cache_disk_bytes == 0 {
        return Ok(settings);
    }
    settings.cache_dir = resolve_path(
        cli.cache_dir.as_deref(),
        "GOOSE_CACHE_DIR",
        toml.cache_dir.as_deref(),
    );
    if settings.cache_dir.as_deref() == Some(Path::new(AUTO_CACHE_DIR)) {
        settings.cache_dir = None;
        settings.detect_cache_dir();
    }
    if settings.cache_dir.is_none() {
        settings.cache_dir = scratch_dir.and_then(goose_io::CacheSettings::implicit_cache_dir);
    }
    Ok(settings)
}

/// [`resolve_cache_settings`] for a long-running coordinator or worker, which also uses
/// detected instance storage when nothing names a directory. One-shot commands do not, since
/// they would compete for the volume with the node they run next to.
pub fn resolve_node_cache_settings(
    cli: &ObjectCacheArgs,
    toml: &config::CacheSection,
    scratch_dir: Option<&Path>,
) -> exn::Result<goose_io::caching::CacheSettings, CliError> {
    let mut settings = resolve_cache_settings(cli, toml, scratch_dir)?;
    // A memory-backed scratch directory declines the cache. Do not look elsewhere then.
    if scratch_dir.is_none() {
        settings.detect_cache_dir();
    }
    Ok(settings)
}

pub(crate) fn prepare_local_warehouse(
    warehouse: Option<&str>,
    create: bool,
) -> exn::Result<Option<PathBuf>, CliError> {
    let Some(location) = warehouse.filter(|location| {
        *location != ":memory:"
            && !goose_io::is_remote_uri(location)
            && !goose_sample::is_sample_uri(location)
    }) else {
        return Ok(None);
    };
    if goose_io::is_stdin_location(location) {
        exn::bail!(CliError::invalid_arg("Stdin cannot be used as a warehouse"));
    }
    let dir = goose_io::local_path_from_location(location).map_err(CliError::from_io)?;
    if dir.is_file() || goose_io::goose_db::is_goose_location(location) {
        let literal = location.replace('\'', "''");
        let example = format!("SELECT * FROM '{literal}'")
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('$', "\\$")
            .replace('`', "\\`");
        exn::bail!(CliError::invalid_arg(format!(
            "Warehouse '{}' is a data file, not a directory; run: goose \"{example}\"",
            dir.display(),
        )));
    }
    if create {
        std::fs::create_dir_all(&dir).map_err(|error| {
            CliError::invalid_arg(format!(
                "Cannot open warehouse directory {}: {error}",
                dir.display()
            ))
        })?;
    }
    Ok(Some(dir))
}

/// Validates a lowercase identifier (`[a-z][a-z0-9_-]{0,62}`) shared by Flock names and job tags.
pub(crate) fn is_lower_slug(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && name.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
}

/// Ensures `path` exists as a private (`0o700` on Unix) directory. Existing directories are not
/// re-chmodded unless `tighten_existing` is requested so shared parent directories such as `/tmp`
/// never fail with `EPERM`.
pub(crate) fn create_private_dir(path: &Path, tighten_existing: bool) -> io::Result<()> {
    let existed = path.exists();
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder.create(path)?;
    #[cfg(unix)]
    if tighten_existing || !existed {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    }
    #[cfg(not(unix))]
    let _ = (existed, tighten_existing);
    Ok(())
}

/// Opens a file with `0o600` creation mode on Unix.
pub(crate) fn open_private_file(
    path: &Path,
    options: &mut fs::OpenOptions,
) -> io::Result<fs::File> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path)
}

/// Creates or truncates `path` with `0o600` permissions on Unix and writes `content`.
pub(crate) fn write_private_file(path: &Path, content: &[u8]) -> io::Result<()> {
    let mut file = open_private_file(
        path,
        fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true),
    )?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    file.write_all(content)
}

/// Coordinates non-overlapping background reconciliation of deferred spill files, aborted uploads,
/// and remote shuffle cleanup jobs across long-running `serve` and `worker` loops.
#[derive(Clone, Default)]
pub(crate) struct BackgroundReconciler {
    inflight: Arc<AtomicBool>,
}

impl BackgroundReconciler {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Spawns a single background reconciliation pass if spill reconciliation is due or pending
    /// upload/shuffle cleanups exist and no pass is currently running.
    pub(crate) fn maybe_spawn(&self, spill_due: bool, owner_label: Option<&str>) {
        let shuffle_due = goose_io::IoGlobalContext::current().pending_segment_aborts() > 0
            || goose_exec::ExecGlobalContext::current().pending_shuffle_cleanups() > 0;
        if !(spill_due || shuffle_due) {
            return;
        }
        if self
            .inflight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let inflight = Arc::clone(&self.inflight);
        let label = owner_label.map(str::to_owned);
        goose_exec::ExecGlobalContext::current().spawn_background_reconcile(move || {
            struct ResetGuard(Arc<AtomicBool>);
            impl Drop for ResetGuard {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }
            let _reset = ResetGuard(inflight);
            if spill_due {
                let reconciled = goose_io::IoGlobalContext::current()
                    .spill_governor()
                    .reconcile_cleanup();
                if reconciled > 0 {
                    if let Some(prefix) = label.as_deref() {
                        log::info!(
                            "{prefix} spill governor reconciled {reconciled} deferred spill file(s)"
                        );
                    } else {
                        log::info!("Spill governor reconciled {reconciled} deferred spill file(s)");
                    }
                }
            }
            let shuffle_reconciled =
                goose_exec::ExecGlobalContext::current().reconcile_shuffle_cleanup_due();
            if shuffle_reconciled > 0 && label.is_none() {
                log::info!(
                    "Shuffle cleanup reconciled {shuffle_reconciled} deferred remote shuffle job(s)"
                );
            }
            let _ = goose_io::IoGlobalContext::current().reconcile_aborted_uploads_due();
        });
    }
}

/// Synchronously reconciles deferred spill files, aborted uploads, and remote shuffle cleanups
/// during daemon shutdown.
pub(crate) fn reconcile_shutdown() {
    let _ = goose_io::IoGlobalContext::current()
        .spill_governor()
        .reconcile_cleanup();
    let _ = goose_io::IoGlobalContext::current().reconcile_aborted_uploads();
    let _ = goose_exec::ExecGlobalContext::current().reconcile_shuffle_cleanup();
}

/// The Goose writer already synced the contents. Only the Unix mode change
/// needs another sync before the staged result is published.
#[cfg(unix)]
pub(crate) fn set_private_result_permissions(path: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let file = std::fs::File::open(path)?;
    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
    file.sync_all()
}

pub(crate) async fn open_cache(
    c: &goose_io::caching::CacheSettings,
    scope: &str,
) -> exn::Result<(), CliError> {
    use goose_io::LocalFileStore;
    use goose_io::caching::CachingObjectStore;
    use goose_io::caching::install_process_cache;
    if c.disabled() {
        return Ok(());
    }
    if let Some(dir) = &c.cache_dir {
        let opened = CachingObjectStore::open(
            &dir.join(scope),
            c,
            std::sync::Arc::new(LocalFileStore::default()),
        )
        .await;
        let store = match opened {
            Ok(store) => store,
            // Local object cache is an optional performance tier and must never prevent a node
            // from starting on a full, read-only, or degraded volume; queries transparently fall
            // back to the backing store.
            Err(error) => {
                log::warn!(
                    "Object cache at {} disabled during startup (bypassing to origin): {}",
                    dir.display(),
                    error.message
                );
                eprintln!(
                    "warning: object cache at {} skipped: {}",
                    dir.display(),
                    error.message
                );
                return Ok(());
            }
        };
        if c.cache_dir_detected {
            eprintln!(
                "Object cache: using instance storage {} (--cache-disk 0 disables it)",
                dir.display()
            );
        }
        install_process_cache(std::sync::Arc::new(store)).map_err(CliError::from_io)?;
    }
    Ok(())
}

pub(crate) async fn close_cache() -> exn::Result<(), CliError> {
    if goose_io::caching::process_cache().is_some() {
        goose_io::caching::close_process_cache()
            .await
            .map_err(CliError::from_io)?;
        eprintln!("Object cache closed warm.");
    }
    Ok(())
}
