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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
use std::ffi::CString;
use std::fs::File;
use std::fs::OpenOptions;
#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
use std::os::unix::ffi::OsStrExt;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::UNIX_EPOCH;

use crate::IoError;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::child_uri;
use crate::opendal_store::OpenDalObjectStore;
use crate::opendal_store::RemoteCommitArtifacts;
use crate::opendal_store::is_remote_uri;
use crate::opendal_store::local_path_from_location;
use crate::opendal_store::redact_uri;
use crate::sink::SinkCommitSummary;
use crate::sink::SinkConfig;
use crate::sink::SinkFormat;
use crate::sink::SinkWriteMode;
use crate::sink::StagedDataFile;
#[cfg(windows)]
use crate::windows_file::file_handle_identity;

pub(crate) const STAGING_DIR_PREFIX: &str = ".goose-tmp-";

/// Generates a unique run ID for staging directories and append-safe shard filenames.
pub fn new_run_id() -> String {
    new_run_id_for_host(&crate::object_store::ambient_host())
}

pub fn new_run_id_for_host(host: &goose_ir::GlobalContext) -> String {
    let seq = goose_ir::GlobalContext::next_opaque_id();
    let nanos = host
        .now_system_time()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("{:x}-{:x}-{}", std::process::id(), nanos, seq)
}

pub(crate) fn validate_sink_run_id(run_id: &str) -> exn::Result<(), IoError> {
    if run_id.is_empty()
        || run_id.len() > 128
        || !run_id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err(exn::Exn::new(IoError::invalid_sql("Invalid sink run ID")));
    }
    Ok(())
}

pub(crate) fn validate_staging_dir(target: &Path, dir: &Path) -> exn::Result<(), IoError> {
    validate_staging_dir_location(&target.to_string_lossy(), dir)
}

pub(crate) fn validate_staging_dir_location(
    target_location: &str,
    dir: &Path,
) -> exn::Result<(), IoError> {
    let id = dir
        .file_name()
        .and_then(|name| name.to_str())
        .and_then(|name| name.strip_prefix(STAGING_DIR_PREFIX))
        .ok_or_else(|| IoError::invalid_sql("Invalid sink staging directory name"))?;
    validate_sink_run_id(id)?;
    if raw_staging_dir_for_location(target_location, id) != dir {
        return Err(exn::Exn::new(IoError::internal(
            "Sink staging directory is outside the target's parent",
        )));
    }
    if !is_remote_uri(target_location) && dir.symlink_metadata().is_ok_and(|meta| !meta.is_dir()) {
        return Err(exn::Exn::new(IoError::internal(
            "Sink staging path must be a directory",
        )));
    }
    Ok(())
}

pub(crate) fn validate_relative_file(path: &Path) -> exn::Result<(), IoError> {
    if path.to_str().is_none_or(|path| {
        path.contains(['\0', '\\']) || path.split('/').any(|part| matches!(part, "" | "." | ".."))
    }) || path
        .components()
        .any(|component| !matches!(component, std::path::Component::Normal(_)))
    {
        return Err(exn::Exn::new(IoError::internal(
            "Expected a relative sink file path with normal components",
        )));
    }
    Ok(())
}

/// Keeps the publication lock held until its directory entry is removed.
pub struct SinkTargetLock {
    path: PathBuf,
    file: File,
}

impl Drop for SinkTargetLock {
    fn drop(&mut self) {
        if lock_entry_matches(&self.file, &self.path).unwrap_or(false) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

#[cfg(unix)]
fn lock_entry_matches(file: &File, path: &Path) -> std::io::Result<bool> {
    let opened = file.metadata()?;
    let linked = path.symlink_metadata()?;
    Ok(linked.is_file() && opened.ino() == linked.ino() && opened.dev() == linked.dev())
}

#[cfg(windows)]
fn lock_entry_matches(file: &File, path: &Path) -> std::io::Result<bool> {
    if !path.symlink_metadata()?.is_file() {
        return Ok(false);
    }
    Ok(file_handle_identity(file)? == file_handle_identity(&File::open(path)?)?)
}

#[cfg(not(any(unix, windows)))]
fn lock_entry_matches(_file: &File, _path: &Path) -> std::io::Result<bool> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "Sink lock identity is unavailable",
    ))
}

/// Recheck the resolved destination after acquiring the publication lock.
pub(crate) fn lock_dataset_target(
    config: &SinkConfig,
    outcomes: &[crate::sink::DriverSinkOutcome],
) -> exn::Result<SinkTargetLock, IoError> {
    let lh = crate::LakehouseGlobalContext::of(&crate::object_store::ambient_host());
    lock_dataset_target_in(&lh, config, outcomes)
}

pub(crate) fn lock_dataset_target_in(
    lh: &crate::LakehouseGlobalContext,
    config: &SinkConfig,
    outcomes: &[crate::sink::DriverSinkOutcome],
) -> exn::Result<SinkTargetLock, IoError> {
    let guard = lock_sink_target(&config.target_path)?;
    config.validate_dataset_target(&config.target_location())?;
    if config.write_mode == SinkWriteMode::Overwrite
        && config.format != SinkFormat::Iceberg
        && !config.is_single_file_target()
    {
        let current = directory_inventory(&config.target_path)?;
        let baselines = lh.services.baselines.lock();
        for outcome in outcomes {
            if let Some(baseline) = baselines.get(&outcome.staging_dir)
                && baseline.clone()? != current
            {
                exn::bail!(IoError::cas_conflict(format!(
                    "Concurrent modification of {} during overwrite",
                    config.target_path.display()
                )));
            }
        }
    }
    Ok(guard)
}

// A driver can call a publication helper directly or from inside commit_sink.
// A cloned config must neither extend ownership nor authorize a different target.
fn custom_lock(
    config: &SinkConfig,
) -> exn::Result<Arc<parking_lot::Mutex<SinkTargetLock>>, IoError> {
    if let Some(token) = &config.publication_lock {
        return token
            .0
            .upgrade()
            .ok_or_else(|| IoError::cas_conflict("Sink commit ended").into());
    }
    Ok(Arc::new(parking_lot::Mutex::new(lock_sink_target(
        &config.target_path,
    )?)))
}

fn borrow_lock<'a>(
    lock: &'a parking_lot::Mutex<SinkTargetLock>,
    config: &SinkConfig,
) -> exn::Result<parking_lot::MutexGuard<'a, SinkTargetLock>, IoError> {
    let guard = lock
        .try_lock()
        .ok_or_else(|| IoError::cas_conflict("Sink commit in progress"))?;
    if guard.path != lock_path(&crate::policy::absolute_write_path(&config.target_path)?)?
        || !lock_entry_matches(&guard.file, &guard.path).unwrap_or(false)
    {
        exn::bail!(IoError::cas_conflict("Sink publication lock changed"));
    }
    config.validate_dataset_target(&config.target_location())?;
    Ok(guard)
}

fn lock_path(target: &Path) -> exn::Result<PathBuf, IoError> {
    reject_target_symlink(target)?;
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = target
        .file_name()
        .ok_or_else(|| IoError::internal("Sink target must name a file or directory"))?;
    let mut lock_name = std::ffi::OsString::from(".goose-lock-");
    lock_name.push(name);
    std::fs::create_dir_all(parent)
        .map_err(|e| IoError::internal(format!("Failed to create {}: {e}", parent.display())))?;
    let path = parent
        .canonicalize()
        .map_err(|e| crate::local_access_error(parent, e))?
        .join(lock_name);
    Ok(path)
}

pub fn lock_sink_target(target: &Path) -> exn::Result<SinkTargetLock, IoError> {
    let target = crate::policy::absolute_write_path(target)?;
    let path = lock_path(&target)?;
    #[cfg(windows)]
    let mut delete_pending_retries = 0u32;
    loop {
        let file = match open_lock_file(&path) {
            Ok(file) => file,
            #[cfg(windows)]
            Err(error)
                if error.kind() == std::io::ErrorKind::PermissionDenied
                    && delete_pending_retries < 250 =>
            {
                delete_pending_retries += 1;
                std::thread::sleep(std::time::Duration::from_millis(2));
                continue;
            }
            Err(e) => {
                exn::bail!(IoError::internal(format!(
                    "Failed to open sink lock {}: {e}",
                    path.display()
                )));
            }
        };
        file.lock().map_err(|e| {
            IoError::internal(format!(
                "Failed to lock sink target {}: {e}",
                target.display()
            ))
        })?;
        match lock_entry_matches(&file, &path) {
            Ok(true) => {
                let guard = SinkTargetLock { path, file };
                reject_target_symlink(&target)?;
                return Ok(guard);
            }
            Ok(false) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            #[cfg(windows)]
            Err(error)
                if error.kind() == std::io::ErrorKind::PermissionDenied
                    && delete_pending_retries < 250 =>
            {
                drop(file);
                delete_pending_retries += 1;
                std::thread::sleep(std::time::Duration::from_millis(2));
            }
            Err(error) => exn::bail!(IoError::internal(format!(
                "Failed to verify sink lock: {error}"
            ))),
        }
        // A previous holder removed this inode as it released its lock. Reopen
        // the published entry before proceeding so queued writers cannot split.
    }
}

/// Opens a private regular lock file without following a symlink on Unix.
pub fn open_lock_file(path: &Path) -> std::io::Result<File> {
    if path.symlink_metadata().is_ok_and(|meta| !meta.is_file()) {
        return Err(std::io::Error::other("Lock entry must be a regular file"));
    }
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options.open(path)
}

fn reject_target_symlink(target: &Path) -> exn::Result<(), IoError> {
    if target
        .symlink_metadata()
        .is_ok_and(|meta| meta.file_type().is_symlink())
    {
        exn::bail!(IoError::internal(format!(
            "Sink target cannot be a symlink: {}",
            target.display()
        )));
    }
    Ok(())
}

/// Computes a staging directory for either a local filesystem path/URI (sibling on the same
/// mount point for atomic rename) or a remote object-storage URI (`s3://`, `gs://`, `az://`)
/// using a purely logical virtual path (remote sinks encode 100% in memory with zero local
/// filesystem touches).
pub(crate) fn raw_staging_dir_for_location(target_location: &str, run_id: &str) -> PathBuf {
    if is_remote_uri(target_location) {
        return PathBuf::from("remote-staging").join(format!("{STAGING_DIR_PREFIX}{run_id}"));
    }
    let resolved = local_path_from_location(target_location)
        .unwrap_or_else(|_| PathBuf::from(target_location));
    let parent = resolved
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    parent.join(format!("{STAGING_DIR_PREFIX}{run_id}"))
}

/// Computes a sibling staging directory path on the same filesystem as `target_path`
/// so atomic renames never cross mount points and never pollute `target_path` on error.
pub fn staging_dir_for(target_path: &Path, run_id: &str) -> PathBuf {
    let host = crate::object_store::ambient_host();
    let lh = crate::LakehouseGlobalContext::of(&host);
    staging_dir_for_in(&host, &lh, target_path, run_id)
}

pub fn staging_dir_for_in(
    host: &goose_ir::GlobalContext,
    lh: &crate::LakehouseGlobalContext,
    target_path: &Path,
    run_id: &str,
) -> PathBuf {
    let location = target_path.to_string_lossy();
    let stage = raw_staging_dir_for_location(&location, run_id);
    // The coordinator allocates the stage before starting the input pipeline.
    // Drivers may open later, after a blocking aggregate has read the entire table.
    if !is_remote_uri(&location)
        && let Ok(target) = crate::glob_hive::absolute_local_path_for_host(host, &location)
    {
        let version = directory_inventory(&target).map_err(|e| (*e).clone());
        lh.services
            .baselines
            .lock()
            .entry(stage.clone())
            .or_insert(version);
    }
    stage
}

// Keep the baseline until cleanup, including across driver threads. Stage
// allocation is infallible, so defer a failed snapshot to overwrite commit.
type Inventory = BTreeMap<PathBuf, (u64, u64)>;
type DirectoryVersion = Result<Arc<Inventory>, IoError>;
pub(crate) type Baselines = parking_lot::Mutex<BTreeMap<PathBuf, DirectoryVersion>>;

fn directory_inventory(target: &Path) -> exn::Result<Arc<Inventory>, IoError> {
    let mut files = Inventory::new();
    match target.symlink_metadata() {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Ok(Arc::new(files)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Arc::new(files)),
        Err(e) => return Err(crate::local_access_error(target, e).into()),
    }
    // Publication replaces the root inode. Also track individual file versions
    // for in-place changes and appends within existing Hive partitions.
    let mut dirs = vec![target.to_owned()];
    while let Some(dir) = dirs.pop() {
        files.insert(dir.clone(), crate::object_store::local::file_version(&dir)?);
        for entry in
            crate::local_io::read_dir(&dir).map_err(|e| crate::local_access_error(&dir, e))?
        {
            let entry = entry.map_err(|e| crate::local_access_error(&dir, e))?;
            let path = entry.path();
            let kind = entry
                .file_type()
                .map_err(|e| crate::local_access_error(&path, e))?;
            if kind.is_file() {
                files.insert(
                    path.clone(),
                    crate::object_store::local::file_version(&path)?,
                );
            } else if kind.is_dir()
                && entry
                    .file_name()
                    .to_str()
                    .is_some_and(crate::location::hive_partition)
            {
                dirs.push(path);
            }
        }
    }
    Ok(Arc::new(files))
}

/// Best-effort cleanup of a temporary staging directory.
pub fn cleanup_staging_dir(staging_dir: &Path) {
    let lh = crate::LakehouseGlobalContext::of(&crate::object_store::ambient_host());
    cleanup_staging_dir_in(&lh, staging_dir);
}

pub fn cleanup_staging_dir_in(lh: &crate::LakehouseGlobalContext, staging_dir: &Path) {
    lh.services.baselines.lock().remove(staging_dir);
    if staging_dir.exists() {
        let _ = std::fs::remove_dir_all(staging_dir);
    }
}

pub(crate) fn remote_single_file_staging_prefix(
    target: &str,
    run_id: &str,
) -> exn::Result<String, IoError> {
    let (scheme, path) = target
        .split_once("://")
        .ok_or_else(|| IoError::invalid_sql("Expected a remote sink URI"))?;
    let (parent, file) = path
        .rsplit_once('/')
        .ok_or_else(|| IoError::invalid_sql("A remote single-file sink needs an object key"))?;
    Ok(format!(
        "{scheme}://{parent}/.goose-staged-{run_id}-{file}-"
    ))
}

/// Deletes a remote sink keeps in flight at once, derived from
/// `HostIoScheduler::object_capacity()`.
fn remote_delete_concurrency(host: &goose_ir::GlobalContext) -> usize {
    (goose_vector::io_scheduler::HostIoScheduler::current_for_host(host).object_capacity() / 2)
        .clamp(16, 128)
}

/// Deletes `keys` concurrently, in waves bounded by [`remote_delete_concurrency`], treating a
pub(crate) fn run_cleanup_for_store<T: Send + 'static>(
    store: &OpenDalObjectStore,
    fut: impl std::future::Future<Output = exn::Result<T, IoError>> + Send + 'static,
) -> exn::Result<T, IoError> {
    let io = crate::IoGlobalContext::of(&store.host);
    let deadline = goose_vector::QueryDeadline::after_ms_for_host(&store.host, Some(15_000));
    crate::object_store::run_io_for_host(&store.host, &io, async move {
        crate::object_store::before_deadline(deadline, fut).await
    })
}

/// missing object as deleted. Best-effort `cleanup` uses the cleanup deadline for each batch and
/// continues past failures. Otherwise the first failure is returned once its batch settles.
pub(crate) fn delete_remote_objects(
    store: &OpenDalObjectStore,
    keys: &[String],
    cleanup: bool,
) -> exn::Result<(), IoError> {
    let io = crate::IoGlobalContext::of(&store.host);
    for batch in keys.chunks(remote_delete_concurrency(&store.host)) {
        let st = store.clone();
        let batch = batch.to_vec();
        let deletes = async move {
            let deletes = batch
                .iter()
                .map(|key| -> crate::BoxFuture<'_, exn::Result<_, IoError>> {
                    let st = &st;
                    Box::pin(async move {
                        Ok(match st.delete_object(key).await {
                            Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => Ok(()),
                            result => result,
                        })
                    })
                })
                .collect();
            crate::object_store::JoinAllResults::new(deletes).await
        };
        let results = if cleanup {
            run_cleanup_for_store(store, deletes)
        } else {
            crate::object_store::run_io_for_host(&store.host, &io, deletes)
        };
        let first_error =
            results.and_then(|results| results.into_iter().collect::<exn::Result<(), _>>());
        if !cleanup {
            first_error?;
        }
    }
    Ok(())
}

pub(crate) fn publish_remote_single_file(
    store: &OpenDalObjectStore,
    mode: SinkWriteMode,
    target: &str,
    file: &StagedDataFile,
) -> exn::Result<u64, IoError> {
    let uri = file
        .remote_uri
        .as_deref()
        .ok_or_else(|| IoError::internal("Remote sink requires a remote staged object"))?;
    if crate::same_storage_location(uri, target) {
        if mode == SinkWriteMode::ErrorIfExists {
            return Ok(file.bytes_written);
        }
        exn::bail!(IoError::internal(
            "Invalid remote single-file staging object"
        ));
    }
    let io = crate::IoGlobalContext::of(&store.host);
    let st = store.clone();
    let uri_c = uri.to_owned();
    let target_c = target.to_owned();
    let len = file.bytes_written;
    crate::object_store::run_io_for_host(&store.host, &io, async move {
        st.publish_staged(&uri_c, &target_c, len, mode == SinkWriteMode::ErrorIfExists)
            .await
    })?;
    let st = store.clone();
    let uri_c = uri.to_owned();
    if let Err(error) = run_cleanup_for_store(store, async move { st.delete_object(&uri_c).await })
    {
        log::warn!("Failed to remove published sink staging object: {error}");
    }
    Ok(len)
}

/// Creates only ordinary directories below the sink's trusted root.
pub(crate) fn ensure_directories(root: &Path, relative: &Path) -> exn::Result<(), IoError> {
    match std::fs::create_dir(root) {
        Ok(()) => {}
        Err(e)
            if e.kind() == std::io::ErrorKind::AlreadyExists
                && root.symlink_metadata().is_ok_and(|m| m.is_dir()) => {}
        Err(e) => {
            return Err(exn::Exn::new(IoError::internal(format!(
                "Failed to create directory {}: {e}",
                root.display()
            ))));
        }
    }
    let mut path = root.to_path_buf();
    for component in relative.components() {
        let std::path::Component::Normal(name) = component else {
            return Err(exn::Exn::new(IoError::invalid_sql(
                "Invalid sink directory component",
            )));
        };
        path.push(name);
        match std::fs::create_dir(&path) {
            Ok(()) => {}
            Err(e)
                if e.kind() == std::io::ErrorKind::AlreadyExists
                    && path.symlink_metadata().is_ok_and(|m| m.is_dir()) => {}
            Err(e) => {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Failed to create directory {}: {e}",
                    path.display()
                ))));
            }
        }
    }
    Ok(())
}

fn publish_single_file(mode: SinkWriteMode, src: &Path, dst: &Path) -> exn::Result<(), IoError> {
    let device =
        crate::local_io::Device::for_parent(dst).map_err(|e| crate::local_access_error(dst, e))?;
    let _publish = device.acquire(0)?;
    let result = if mode == SinkWriteMode::ErrorIfExists {
        std::fs::hard_link(src, dst)
    } else {
        std::fs::rename(src, dst)
    };
    result.map_err(|e| {
        let msg = format!(
            "Failed to publish {} as {}: {e}",
            src.display(),
            dst.display()
        );
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            exn::Exn::new(IoError::cas_conflict(msg))
        } else {
            exn::Exn::new(IoError::internal(msg))
        }
    })
}

pub(crate) fn dir_is_empty(path: &Path) -> exn::Result<bool, IoError> {
    let mut rd = crate::local_io::read_dir(path)
        .map_err(|e| IoError::internal(format!("Failed to read dir {}: {e}", path.display())))?;
    Ok(rd.next().is_none())
}

pub(crate) fn validate_local_dir_overwrite_target(config: &SinkConfig) -> exn::Result<(), IoError> {
    let target = crate::policy::absolute_write_path(&config.target_path)?;
    match target.symlink_metadata() {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => exn::bail!(IoError::cas_conflict("Sink target must be a directory")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(crate::local_access_error(&target, error).into()),
    }
    let custom = config.resolve_custom_driver()?;
    let expected_ext = config.part_file_extension();
    let mut dirs = vec![target.clone()];
    while let Some(dir) = dirs.pop() {
        for entry in
            crate::local_io::read_dir(&dir).map_err(|e| crate::local_access_error(&dir, e))?
        {
            let entry = entry.map_err(|e| crate::local_access_error(&dir, e))?;
            let path = entry.path();
            let kind = entry
                .file_type()
                .map_err(|e| crate::local_access_error(&path, e))?;
            let name_os = entry.file_name();
            let display_path = path.display().to_string();
            let Some(name) = name_os.to_str() else {
                exn::bail!(crate::dataset_layout::destructive_entry_error(
                    crate::dataset_layout::DatasetEntryKind::ForeignUnknown,
                    &display_path
                ));
            };
            let rel = path
                .strip_prefix(&target)
                .ok()
                .and_then(|p| p.to_str())
                .map(|s| s.replace('\\', "/"))
                .unwrap_or_else(|| name.to_owned());
            let entry_kind =
                crate::dataset_layout::classify_relative_entry(&rel, kind.is_dir(), expected_ext);
            match entry_kind {
                crate::dataset_layout::DatasetEntryKind::HivePartitionDir if kind.is_dir() => {
                    dirs.push(path);
                }
                crate::dataset_layout::DatasetEntryKind::ForeignBenignSidecar
                | crate::dataset_layout::DatasetEntryKind::GooseLockSidecar
                    if !kind.is_symlink() =>
                {
                    if name.ends_with("$folder$") {
                        let byte_len = if kind.is_file() {
                            entry
                                .metadata()
                                .map_err(|e| crate::local_access_error(&path, e))?
                                .len()
                        } else {
                            1
                        };
                        if !crate::dataset_layout::is_benign_folder_marker(
                            name,
                            kind.is_dir(),
                            byte_len,
                        ) {
                            exn::bail!(crate::dataset_layout::destructive_entry_error(
                                crate::dataset_layout::DatasetEntryKind::ForeignUnknown,
                                &display_path
                            ));
                        }
                    }
                    // Benign foreign markers (`_SUCCESS`, `._SUCCESS.crc`, `_temporary/`, etc.)
                    // and Goose lock sidecars are safe to sweep once the rest of the tree passes.
                }
                crate::dataset_layout::DatasetEntryKind::DataFile if kind.is_file() => {}
                crate::dataset_layout::DatasetEntryKind::ForeignTableControlDir => {
                    exn::bail!(crate::dataset_layout::destructive_entry_error(
                        entry_kind,
                        &display_path
                    ));
                }
                _ => {
                    let custom_match = kind.is_file()
                        && !name.starts_with(['.', '_'])
                        && custom.as_ref().is_some_and(|driver| {
                            path.extension().and_then(|e| e.to_str()).is_some_and(|e| {
                                e.eq_ignore_ascii_case(driver.sink_file_extension())
                                    || driver
                                        .extensions()
                                        .iter()
                                        .any(|ext| e.eq_ignore_ascii_case(ext))
                            })
                        });
                    if !custom_match {
                        exn::bail!(crate::dataset_layout::destructive_entry_error(
                            entry_kind,
                            &display_path
                        ));
                    }
                }
            }
        }
    }
    Ok(())
}

fn link_existing_tree(source: &Path, destination: &Path) -> exn::Result<(), IoError> {
    for entry in crate::local_io::read_dir(source)
        .map_err(|e| IoError::internal(format!("Failed to read {}: {e}", source.display())))?
    {
        let entry = entry.map_err(|e| IoError::internal(e.to_string()))?;
        let from = entry.path();
        let to = destination.join(entry.file_name());
        let ty = entry
            .file_type()
            .map_err(|e| IoError::internal(e.to_string()))?;
        if ty.is_dir() {
            std::fs::create_dir(&to).map_err(|e| {
                IoError::internal(format!("Failed to create {}: {e}", to.display()))
            })?;
            link_existing_tree(&from, &to)?;
        } else if ty.is_file() {
            std::fs::hard_link(&from, &to).map_err(|e| {
                IoError::internal(format!("Failed to preserve {}: {e}", from.display()))
            })?;
        } else {
            return Err(exn::Exn::new(IoError::internal(format!(
                "Cannot append to a dataset containing a non-regular entry: {}",
                from.display()
            ))));
        }
    }
    Ok(())
}

#[cfg(any(target_os = "macos", all(target_os = "linux", target_env = "gnu")))]
fn replace_directory(target: &Path, replacement: &Path) -> std::io::Result<()> {
    let from = CString::new(replacement.as_os_str().as_bytes())?;
    let to = CString::new(target.as_os_str().as_bytes())?;
    // SAFETY: Both arguments are valid NUL-terminated paths and remain live for
    // the syscall. On success the old directory moves to the staging path.
    let rc = unsafe {
        #[cfg(target_os = "macos")]
        {
            libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_SWAP)
        }
        #[cfg(all(target_os = "linux", target_env = "gnu"))]
        {
            libc::renameat2(
                libc::AT_FDCWD,
                from.as_ptr(),
                libc::AT_FDCWD,
                to.as_ptr(),
                libc::RENAME_EXCHANGE,
            )
        }
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(any(target_os = "macos", all(target_os = "linux", target_env = "gnu"))))]
fn replace_directory(target: &Path, replacement: &Path) -> std::io::Result<()> {
    // The target lock serializes writers on platforms without directory exchange.
    let backup = replacement.with_extension("backup");
    std::fs::rename(target, &backup)?;
    if let Err(e) = std::fs::rename(replacement, target) {
        std::fs::rename(&backup, target)?;
        return Err(e);
    }
    cleanup_staging_dir(&backup);
    Ok(())
}

/// Publishes one custom output file using a filesystem rename or a single object write.
/// For an empty result, the driver supplies a complete empty-format representation.
fn validate_single_file_commit(
    config: &SinkConfig,
    single_label: &str,
    staged_len: usize,
    target_display: &dyn std::fmt::Display,
) -> exn::Result<(), IoError> {
    if !config.partition_by.is_empty() {
        exn::bail!(IoError::data_corruption(format!(
            "Cannot use PARTITION BY with a single {single_label} file target; use a directory path"
        )));
    }
    if config.write_mode == SinkWriteMode::Append {
        let suffix = if config.format == SinkFormat::Parquet {
            "; use a directory target or Iceberg format"
        } else {
            "; use a directory target"
        };
        exn::bail!(IoError::data_corruption(format!(
            "Cannot APPEND to a single {single_label} file{suffix}"
        )));
    }
    if staged_len > 1 {
        exn::bail!(IoError::internal(format!(
            "Cannot commit {staged_len} staged files to single-file target '{target_display}'"
        )));
    }
    Ok(())
}

fn single_file_commit_summary(
    config: &SinkConfig,
    target_path: PathBuf,
    rows_written: u64,
    bytes_written: u64,
    encode_reports: Vec<ParquetEncodeReport>,
) -> SinkCommitSummary {
    SinkCommitSummary {
        output_files: vec![target_path.clone()],
        target_path,
        format: config.format.clone(),
        write_mode: config.write_mode,
        rows_written,
        files_written: 1,
        bytes_written,
        snapshot_id: None,
        format_version: None,
        encode_reports,
    }
}

pub fn commit_custom_single_file(
    config: &SinkConfig,
    files: Vec<StagedDataFile>,
    write_empty: impl FnOnce() -> exn::Result<Vec<u8>, IoError>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let location = config.target_location();
    config
        .credentials
        .location_policy()
        .check_write_path(&location)?;
    let driver = config
        .resolve_custom_driver()?
        .ok_or_else(|| IoError::invalid_sql("Custom commit requires a registered sink driver"))?;
    let label = driver.sink_file_extension();
    let mut owned = config.clone();
    if !is_remote_uri(&location) {
        owned.target_path = local_path_from_location(&location)?;
        owned
            .credentials
            .location_policy()
            .check_contained_write_path(&owned.target_path)?;
        let lock = custom_lock(&owned)?;
        let _guard = borrow_lock(&lock, &owned)?;
        return commit_local_single_file(&owned, files, label, |path| {
            let bytes = write_empty()?;
            crate::local_io::AdmittedFile::write_file(path, &bytes)
                .map_err(|error| crate::local_access_error(path, error))?;
            Ok((bytes.len() as u64, Vec::new()))
        });
    }

    let canonical_target = crate::canonicalize_remote_uri(&location)?;
    let trimmed = canonical_target.trim_end_matches('/');
    let (scheme, path) = trimmed
        .split_once("://")
        .ok_or_else(|| IoError::invalid_sql("Expected a remote sink URI"))?;
    let (parent, target_file) = path
        .rsplit_once('/')
        .ok_or_else(|| IoError::invalid_sql("A remote single-file sink needs an object key"))?;
    validate_single_file_commit(&owned, label, files.len(), &redact_uri(trimmed))?;
    let prefix = format!("{scheme}://{parent}/.goose-staged-");
    let mut staged_files = Vec::with_capacity(files.len());
    for mut file in files {
        let rel = Path::new(&file.relative_path);
        validate_relative_file(rel)?;
        if rel.components().count() != 1 {
            return Err(exn::Exn::new(IoError::internal(
                "Remote staged sink URI does not belong to target location",
            )));
        }
        let raw_uri = file
            .remote_uri
            .as_deref()
            .filter(|uri| is_remote_uri(uri))
            .ok_or_else(|| IoError::internal("Remote sink requires a remote staged object"))?;
        let canonical_uri = crate::canonicalize_remote_uri(raw_uri)?;
        let suffix = format!("-{target_file}-{}", file.relative_path);
        let Some(run_id) = canonical_uri
            .strip_prefix(&prefix)
            .and_then(|rest| rest.strip_suffix(&suffix))
        else {
            exn::bail!(IoError::internal(
                "Remote staged sink URI does not belong to target location"
            ));
        };
        validate_sink_run_id(run_id)?;
        file.remote_uri = Some(canonical_uri);
        staged_files.push(file);
    }
    let store = std::sync::Arc::new(OpenDalObjectStore::from_uri(
        trimmed,
        owned.credentials.clone(),
    )?);
    let mut remote_artifacts = RemoteCommitArtifacts::new(store.clone());
    for file in &staged_files {
        if let Some(uri) = &file.remote_uri {
            remote_artifacts.push(uri.clone());
        }
    }
    commit_remote_single_file(
        &owned,
        RemoteSingleFileCommit {
            store: &store,
            target_location: trimmed,
            trimmed,
            single_label: label,
            staged_files,
            remote_artifacts,
        },
        || Ok((write_empty()?, Vec::new())),
    )
}

/// Atomically replaces a local dataset directory using validated staged parts.
/// Overwriting is allowed only for directories containing the driver's dataset files.
pub fn commit_custom_local_directory(
    config: &SinkConfig,
    files: Vec<StagedDataFile>,
    write_empty: impl FnOnce() -> exn::Result<Vec<u8>, IoError>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let location = config.target_location();
    config
        .credentials
        .location_policy()
        .check_write_path(&location)?;
    if is_remote_uri(&location) {
        exn::bail!(IoError::invalid_sql(
            "Directory exchange requires a local path"
        ));
    }
    let mut local = config.clone();
    local.target_path = local_path_from_location(&location)?;
    local
        .credentials
        .location_policy()
        .check_contained_write_path(&local.target_path)?;
    let lock = custom_lock(&local)?;
    let _guard = borrow_lock(&lock, &local)?;
    if local.write_mode == SinkWriteMode::ErrorIfExists && local.target_path.exists() {
        exn::bail!(IoError::cas_conflict("Custom sink target already exists"));
    }
    if local.target_path.exists() && !local.target_path.is_dir() {
        exn::bail!(IoError::invalid_sql(
            "Custom directory target is an existing file"
        ));
    }
    if local.write_mode == SinkWriteMode::Overwrite {
        validate_local_dir_overwrite_target(&local)?;
    }
    let keep_existing = local.write_mode == SinkWriteMode::Append;
    commit_local_dir_atomic(&local, files, true, false, keep_existing, |path| {
        let bytes = write_empty()?;
        crate::local_io::AdmittedFile::write_file(path, &bytes)
            .map_err(|error| crate::local_access_error(path, error))?;
        Ok((bytes.len() as u64, None))
    })
}

fn validate_local_staged_source(
    config: &SinkConfig,
    file: &StagedDataFile,
) -> exn::Result<(), IoError> {
    if file.remote_uri.is_some() {
        exn::bail!(IoError::invalid_sql(
            "Local sink requires a local staged file"
        ));
    }
    let path = &file.staged_path;
    let location = path
        .to_str()
        .ok_or_else(|| IoError::invalid_sql("Staged sink path must be UTF-8"))?;
    let policy = config.credentials.location_policy();
    policy.check_read_path(location)?;
    policy.check_write_path(location)?;
    policy.check_contained_write_path(path)?;
    if !path
        .symlink_metadata()
        .map_err(|error| crate::local_access_error(path, error))?
        .is_file()
    {
        exn::bail!(IoError::invalid_sql(
            "Staged sink path must be a regular file"
        ));
    }
    Ok(())
}

struct SingleFileCleanup<'a>(&'a Path);

impl Drop for SingleFileCleanup<'_> {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(self.0);
    }
}

pub(crate) fn commit_local_single_file(
    config: &SinkConfig,
    staged_files: Vec<StagedDataFile>,
    single_label: &str,
    write_empty: impl FnOnce(&Path) -> exn::Result<(u64, Vec<ParquetEncodeReport>), IoError>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let target = &config.target_path;
    config
        .credentials
        .location_policy()
        .check_contained_write_path(target)?;
    validate_single_file_commit(config, single_label, staged_files.len(), &target.display())?;
    if config.write_mode == SinkWriteMode::ErrorIfExists && target.exists() {
        exn::bail!(IoError::cas_conflict(format!(
            "Target file already exists: {}",
            target.display()
        )));
    }
    if target.is_dir() {
        exn::bail!(IoError::data_corruption(format!(
            "Target single-file path is an existing directory: {}",
            target.display()
        )));
    }
    if let Some(file) = staged_files.first() {
        validate_relative_file(Path::new(&file.relative_path))?;
        validate_local_staged_source(config, file)?;
    }
    if let Some(parent) = target.parent()
        && !parent.as_os_str().is_empty()
    {
        std::fs::create_dir_all(parent).map_err(|e| {
            IoError::internal(format!("Failed to create {}: {e}", parent.display()))
        })?;
    }
    if let Some(sf) = staged_files.into_iter().next() {
        publish_single_file(config.write_mode, &sf.staged_path, target)?;
        let encode_reports = if config.format == SinkFormat::Parquet {
            sf.encode_report.into_iter().collect()
        } else {
            Vec::new()
        };
        return Ok(single_file_commit_summary(
            config,
            target.clone(),
            sf.rows_written,
            sf.bytes_written,
            encode_reports,
        ));
    }
    let tmp_path = target.with_extension(format!(
        "tmp-{}.{}",
        new_run_id(),
        config.part_file_extension()
    ));
    let _cleanup = SingleFileCleanup(&tmp_path);
    let (bytes_written, encode_reports) = write_empty(&tmp_path)?;
    publish_single_file(config.write_mode, &tmp_path, target)?;
    Ok(single_file_commit_summary(
        config,
        target.clone(),
        0,
        bytes_written,
        encode_reports,
    ))
}

pub(crate) struct RemoteSingleFileCommit<'a> {
    pub(crate) store: &'a OpenDalObjectStore,
    pub(crate) target_location: &'a str,
    pub(crate) trimmed: &'a str,
    pub(crate) single_label: &'a str,
    pub(crate) staged_files: Vec<StagedDataFile>,
    pub(crate) remote_artifacts: RemoteCommitArtifacts,
}

pub(crate) fn commit_remote_single_file(
    config: &SinkConfig,
    mut ctx: RemoteSingleFileCommit<'_>,
    write_empty: impl FnOnce() -> exn::Result<(Vec<u8>, Vec<ParquetEncodeReport>), IoError>,
) -> exn::Result<SinkCommitSummary, IoError> {
    validate_single_file_commit(
        config,
        ctx.single_label,
        ctx.staged_files.len(),
        &redact_uri(ctx.target_location),
    )?;
    if let Some(sf) = ctx.staged_files.into_iter().next() {
        let bytes_written =
            publish_remote_single_file(ctx.store, config.write_mode, ctx.trimmed, &sf)?;
        ctx.remote_artifacts.disarm();
        let encode_reports = if config.format == SinkFormat::Parquet {
            sf.encode_report.into_iter().collect()
        } else {
            Vec::new()
        };
        return Ok(single_file_commit_summary(
            config,
            PathBuf::from(ctx.trimmed),
            sf.rows_written,
            bytes_written,
            encode_reports,
        ));
    }
    let (bytes, encode_reports) = write_empty()?;
    let bytes_written = bytes.len() as u64;
    let io = crate::IoGlobalContext::of(&ctx.store.host);
    let st = ctx.store.clone();
    let trimmed = ctx.trimmed.to_owned();
    if config.write_mode == SinkWriteMode::ErrorIfExists {
        crate::object_store::run_io_for_host(&ctx.store.host, &io, async move {
            st.write_if_not_exists(&trimmed, bytes).await
        })?;
    } else {
        crate::object_store::run_io_for_host(&ctx.store.host, &io, async move {
            st.write_all(&trimmed, bytes).await
        })?;
    }
    ctx.remote_artifacts.disarm();
    Ok(single_file_commit_summary(
        config,
        PathBuf::from(ctx.trimmed),
        0,
        bytes_written,
        encode_reports,
    ))
}

struct CommitStagingDirectory<'a>(&'a Path);

impl Drop for CommitStagingDirectory<'_> {
    fn drop(&mut self) {
        cleanup_staging_dir(self.0);
    }
}

pub(crate) fn commit_local_dir_atomic(
    config: &SinkConfig,
    staged_files: Vec<StagedDataFile>,
    allow_empty_part_on_empty: bool,
    keep_encode_reports: bool,
    keep_existing: bool,
    write_empty: impl FnOnce(&Path) -> exn::Result<(u64, Option<ParquetEncodeReport>), IoError>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let target = &config.target_path;
    config
        .credentials
        .location_policy()
        .check_contained_write_path(target)?;
    let mut seen = BTreeSet::new();
    for file in &staged_files {
        validate_relative_file(Path::new(&file.relative_path))?;
        if !seen.insert(&file.relative_path) {
            exn::bail!(IoError::invalid_sql("Duplicate staged sink file path"));
        }
        validate_local_staged_source(config, file)?;
    }
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    std::fs::create_dir_all(parent)
        .map_err(|e| IoError::internal(format!("Failed to create {}: {e}", parent.display())))?;

    let commit_run = new_run_id();
    let commit_tmp = parent.join(format!(".goose-commit-{commit_run}"));
    std::fs::create_dir(&commit_tmp).map_err(|e| {
        IoError::internal(format!(
            "Failed to create commit staging {}: {e}",
            commit_tmp.display()
        ))
    })?;

    let _cleanup = CommitStagingDirectory(&commit_tmp);
    let build_res =
        (|| -> exn::Result<(Vec<PathBuf>, Vec<ParquetEncodeReport>, u64, u64), IoError> {
            let mut rel_outputs = Vec::new();
            let mut encode_reports = Vec::new();
            let mut rows_written = 0u64;
            let mut bytes_written = 0u64;
            if keep_existing && target.exists() {
                link_existing_tree(target, &commit_tmp)?;
            }

            if staged_files.is_empty() && allow_empty_part_on_empty {
                let custom = config.resolve_custom_driver()?;
                let extension = custom.as_ref().map_or_else(
                    || config.part_file_extension(),
                    |driver| driver.sink_file_extension(),
                );
                let rel = format!("part-{commit_run}-00000.{extension}");
                let empty_path = commit_tmp.join(&rel);
                let (written_bytes, report) = write_empty(&empty_path)?;
                bytes_written = written_bytes;
                rel_outputs.push(PathBuf::from(rel));
                if keep_encode_reports && let Some(rep) = report {
                    encode_reports.push(rep);
                }
            } else {
                for sf in staged_files {
                    let relative = Path::new(&sf.relative_path);
                    let dest_parent = relative.parent().expect("validated relative sink path");
                    ensure_directories(&commit_tmp, dest_parent)?;
                    let dst = commit_tmp.join(relative);
                    let mode = if keep_existing {
                        SinkWriteMode::ErrorIfExists
                    } else {
                        SinkWriteMode::Overwrite
                    };
                    publish_single_file(mode, &sf.staged_path, &dst)?;
                    rows_written += sf.rows_written;
                    bytes_written += sf.bytes_written;
                    rel_outputs.push(PathBuf::from(sf.relative_path));
                    if keep_encode_reports && let Some(report) = sf.encode_report {
                        encode_reports.push(report);
                    }
                }
            }
            Ok((rel_outputs, encode_reports, rows_written, bytes_written))
        })();

    let (rel_outputs, encode_reports, rows_written, bytes_written) = build_res?;

    let device = crate::local_io::Device::for_parent(target)
        .map_err(|e| crate::local_access_error(target, e))?;
    let _publish = device.acquire(0)?;
    let publish = if target.exists() {
        let res = replace_directory(target, &commit_tmp);
        #[cfg(windows)]
        let res = match res {
            Err(ref e)
                if e.kind() == std::io::ErrorKind::PermissionDenied
                    && config.write_mode == SinkWriteMode::Append =>
            {
                publish_windows_append_fallback(target, &commit_tmp, &rel_outputs)?;
                Ok(())
            }
            other => other,
        };
        res
    } else {
        std::fs::rename(&commit_tmp, target)
    };
    publish.map_err(|e| {
        IoError::internal(format!(
            "Failed to publish directory {}: {e}",
            target.display()
        ))
    })?;

    let output_files: Vec<PathBuf> = rel_outputs.into_iter().map(|r| target.join(r)).collect();
    Ok(SinkCommitSummary {
        target_path: target.clone(),
        format: config.format.clone(),
        write_mode: config.write_mode,
        rows_written,
        files_written: output_files.len() as u64,
        bytes_written,
        output_files,
        snapshot_id: None,
        format_version: None,
        encode_reports,
    })
}

/// On Windows, renaming an existing directory fails with `ERROR_ACCESS_DENIED` whenever any
/// reader or catalog entry holds an open handle to an existing file inside it. When the
/// preferred directory swap fails for that reason on a lock-serialized append commit, publish
/// only the newly added files from `commit_tmp` into `target` and surface any rollback errors.
#[cfg(windows)]
fn publish_windows_append_fallback(
    target: &Path,
    commit_tmp: &Path,
    rel_outputs: &[PathBuf],
) -> exn::Result<(), IoError> {
    let mut created = Vec::with_capacity(rel_outputs.len());
    let publish_res = (|| -> exn::Result<(), IoError> {
        for rel in rel_outputs {
            let dest_parent = rel.parent().expect("validated relative sink path");
            ensure_directories(target, dest_parent)?;
            let src = commit_tmp.join(rel);
            let dst = target.join(rel);
            std::fs::hard_link(&src, &dst).map_err(|e| {
                let msg = format!(
                    "Failed to publish {} as {}: {e}",
                    src.display(),
                    dst.display()
                );
                if e.kind() == std::io::ErrorKind::AlreadyExists {
                    exn::Exn::new(IoError::cas_conflict(msg))
                } else {
                    exn::Exn::new(IoError::internal(msg))
                }
            })?;
            created.push(dst);
        }
        Ok(())
    })();

    if let Err(err) = publish_res {
        let mut rollback_errors = Vec::new();
        for path in &created {
            if let Err(remove_err) = std::fs::remove_file(path)
                && remove_err.kind() != std::io::ErrorKind::NotFound
            {
                rollback_errors.push(format!("{}: {remove_err}", path.display()));
            }
        }
        if !rollback_errors.is_empty() {
            exn::bail!(IoError::internal(format!(
                "Failed to append into {} ({err}); rollback left files behind: {}",
                target.display(),
                rollback_errors.join(", ")
            )));
        }
        return Err(err);
    }

    Ok(())
}

pub(crate) struct RemoteDatasetCommit<'a> {
    pub(crate) store: &'a OpenDalObjectStore,
    pub(crate) trimmed: &'a str,
    pub(crate) staged_files: Vec<StagedDataFile>,
    pub(crate) existing_keys: Vec<String>,
    pub(crate) remote_artifacts: RemoteCommitArtifacts,
    pub(crate) allow_empty_part_on_empty: bool,
    pub(crate) keep_encode_reports: bool,
    pub(crate) keep_existing: bool,
}

pub(crate) fn commit_remote_dataset_files(
    config: &SinkConfig,
    mut ctx: RemoteDatasetCommit<'_>,
    write_empty: impl FnOnce() -> exn::Result<(Vec<u8>, Option<ParquetEncodeReport>), IoError>,
) -> exn::Result<SinkCommitSummary, IoError> {
    let mut output_files = Vec::new();
    let mut encode_reports = Vec::new();
    let mut rows_written = 0u64;
    let mut bytes_written = 0u64;

    if ctx.staged_files.is_empty() && ctx.allow_empty_part_on_empty {
        let (data, report) = write_empty()?;
        let key = child_uri(
            ctx.trimmed,
            &format!(
                "part-{}-00000.{}",
                new_run_id_for_host(&ctx.store.host),
                config.part_file_extension()
            ),
        );
        bytes_written = data.len() as u64;
        let io = crate::IoGlobalContext::of(&ctx.store.host);
        let st = ctx.store.clone();
        let key_c = key.clone();
        crate::object_store::run_io_for_host(&ctx.store.host, &io, async move {
            st.write_all(&key_c, data).await
        })?;
        ctx.remote_artifacts.push(key.clone());
        output_files.push(PathBuf::from(key));
        if ctx.keep_encode_reports
            && let Some(rep) = report
        {
            encode_reports.push(rep);
        }
    } else {
        for sf in ctx.staged_files {
            let expected_key = child_uri(ctx.trimmed, &sf.relative_path);
            let key = sf
                .remote_uri
                .ok_or_else(|| IoError::internal("Remote sink requires a remote staged object"))?;
            if key != expected_key {
                exn::bail!(IoError::internal(
                    "Remote staged URI does not match relative target path"
                ));
            }
            rows_written += sf.rows_written;
            bytes_written += sf.bytes_written;
            output_files.push(PathBuf::from(key));
            if ctx.keep_encode_reports
                && let Some(report) = sf.encode_report
            {
                encode_reports.push(report);
            }
        }
    }

    ctx.remote_artifacts.disarm();
    if config.write_mode == SinkWriteMode::Overwrite && !ctx.keep_existing {
        let new_set: BTreeSet<String> = output_files
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect();
        let stale: Vec<String> = ctx
            .existing_keys
            .into_iter()
            .filter(|old_key| !new_set.contains(old_key))
            .collect();
        delete_remote_objects(ctx.store, &stale, false).map_err(IoError::after_sink_publication)?;
    }

    Ok(SinkCommitSummary {
        target_path: PathBuf::from(ctx.trimmed),
        format: config.format.clone(),
        write_mode: config.write_mode,
        rows_written,
        files_written: output_files.len() as u64,
        bytes_written,
        output_files,
        snapshot_id: None,
        format_version: None,
        encode_reports,
    })
}
