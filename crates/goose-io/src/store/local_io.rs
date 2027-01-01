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

use std::fs::File;
use std::fs::Metadata;
use std::fs::OpenOptions;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::io::{self};
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use goose_ir::TenantTag;

use crate::IoError;
use crate::IoGlobalContext;
use crate::io_scheduler::WeightedIoLimiter;
use crate::io_scheduler::WeightedIoPermit;

/// The admission queue of a local device. Spill files also hold the device's reserved spill
/// slots. Under an entered interrupt scope, a queued wait stops when the scope is
/// interrupted.
#[derive(Clone)]
pub struct Device {
    tenant: TenantTag,
    pub shared: Arc<WeightedIoLimiter>,
    pub spill: Option<Arc<WeightedIoLimiter>>,
}

impl std::fmt::Debug for Device {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Device").finish_non_exhaustive()
    }
}

impl Device {
    fn id(metadata: &Metadata) -> u64 {
        #[cfg(unix)]
        let id = std::os::unix::fs::MetadataExt::dev(metadata);
        #[cfg(not(unix))]
        let id = {
            let _ = metadata;
            0
        };
        id
    }

    pub fn for_file(metadata: &Metadata) -> Self {
        Self::for_kind(metadata, false)
    }

    pub fn for_file_in(io: &IoGlobalContext, metadata: &Metadata) -> Self {
        Self::for_kind_in(io, metadata, false)
    }

    /// A spill file's device. Its I/O takes a shared slot when one is free and otherwise
    /// waits for a slot reserved for spill, so other traffic cannot stall it.
    pub fn for_spill_file(metadata: &Metadata) -> Self {
        Self::for_kind(metadata, true)
    }

    pub fn for_spill_file_in(io: &IoGlobalContext, metadata: &Metadata) -> Self {
        Self::for_kind_in(io, metadata, true)
    }

    fn for_kind(metadata: &Metadata, spill: bool) -> Self {
        Self::for_kind_in(&crate::object_store::default_io(), metadata, spill)
    }

    fn for_kind_in(io: &IoGlobalContext, metadata: &Metadata, spill: bool) -> Self {
        let devices = &io.devices;
        let id = Self::id(metadata);
        Self {
            tenant: TenantTag::default(),
            shared: devices.disk(id),
            spill: spill.then(|| devices.spill_reserve(id)),
        }
    }

    pub fn with_tenant(mut self, tenant: TenantTag) -> Self {
        self.tenant = tenant;
        self
    }

    pub fn for_parent(path: &std::path::Path) -> io::Result<Self> {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        Ok(Self::for_file(&std::fs::metadata(parent)?))
    }
    pub(crate) async fn acquire_async(
        &self,
        bytes: u64,
    ) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        crate::object_store::before_deadline(crate::object_store::io_deadline(), async {
            let request = crate::object_store::IoRequestContext::for_poll().await;
            Ok(self.shared.acquire(request.tenant(), bytes).await)
        })
        .await
    }
    pub fn acquire(&self, bytes: usize) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        let tenant = &self.tenant;
        if let Some(reserve) = &self.spill {
            if let Some(permit) = self.shared.try_acquire(tenant, bytes as u64) {
                return Ok(permit);
            }
            return Self::wait(reserve, tenant, bytes);
        }
        Self::wait(&self.shared, tenant, bytes)
    }

    fn wait<'a>(
        queue: &'a WeightedIoLimiter,
        tenant: &TenantTag,
        bytes: usize,
    ) -> exn::Result<WeightedIoPermit<'a>, IoError> {
        let deadline = crate::object_store::io_deadline();
        if goose_vector::io_scheduler::interruptible() {
            queue.acquire_blocking_interruptible(
                tenant,
                bytes as u64,
                deadline,
                goose_vector::io_scheduler::INTERRUPT_POLL,
                goose_vector::io_scheduler::interrupted,
            )
        } else {
            queue.acquire_blocking(tenant, bytes as u64, deadline)
        }
    }
    #[cfg(target_os = "linux")]
    pub(crate) fn try_acquire_speculative_owned(
        &self,
        bytes: usize,
    ) -> Option<WeightedIoPermit<'static>> {
        self.shared
            .try_acquire_speculative_owned(&self.tenant, bytes as u64)
    }
    #[cfg(target_os = "linux")]
    pub(crate) fn try_acquire_owned(&self, bytes: usize) -> Option<WeightedIoPermit<'static>> {
        self.shared.try_acquire_owned(&self.tenant, bytes as u64)
    }
    #[cfg(target_os = "linux")]
    pub(crate) fn acquire_blocking_owned(
        &self,
        bytes: usize,
    ) -> exn::Result<WeightedIoPermit<'static>, IoError> {
        let deadline = crate::object_store::io_deadline();
        self.shared
            .acquire_blocking_owned(&self.tenant, bytes as u64, deadline)
    }
}

/// Release admission before yielding entries so recursive traversal never waits on its parent.
pub fn read_dir(
    path: impl AsRef<std::path::Path>,
) -> io::Result<impl Iterator<Item = io::Result<std::fs::DirEntry>>> {
    let path = path.as_ref();
    let device = Device::for_file(&std::fs::metadata(path)?);
    let iter = open_admitted_read_dir(path, &device)?;
    Ok(read_dir_with_device(iter, device))
}

pub fn read_dir_in(
    io: &IoGlobalContext,
    path: &std::path::Path,
) -> io::Result<impl Iterator<Item = io::Result<std::fs::DirEntry>> + use<>> {
    let device = Device::for_file_in(io, &std::fs::metadata(path)?);
    let iter = open_admitted_read_dir(path, &device)?;
    Ok(read_dir_with_device(iter, device))
}

fn open_admitted_read_dir(path: &std::path::Path, device: &Device) -> io::Result<std::fs::ReadDir> {
    let _permit = device
        .acquire(0)
        .map_err(|e| io::Error::other((*e).clone()))?;
    std::fs::read_dir(path)
}

fn read_dir_with_device(
    mut iter: std::fs::ReadDir,
    device: Device,
) -> impl Iterator<Item = io::Result<std::fs::DirEntry>> + use<> {
    let mut entries = std::collections::VecDeque::new();
    let mut done = false;
    std::iter::from_fn(move || {
        if let Some(entry) = entries.pop_front() {
            return Some(entry);
        }
        if done {
            return None;
        }
        let _permit = match device.acquire(0) {
            Ok(permit) => permit,
            Err(error) => {
                done = true;
                return Some(Err(io::Error::other((*error).clone())));
            }
        };
        const GROUP: usize = 64;
        entries.extend(iter.by_ref().take(GROUP));
        done = entries.len() < GROUP;
        entries.pop_front()
    })
}

/// Returns a unique hidden path next to `path` for staging an atomic replacement.
pub fn sibling_temp_path(path: &std::path::Path) -> io::Result<std::path::PathBuf> {
    let name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{} has no file name", path.display()),
        )
    })?;
    let mut temp = std::ffi::OsString::from(".goose-tmp-");
    temp.push(name);
    temp.push(format!(".{}.tmp", crate::new_run_id()));
    Ok(path.with_file_name(temp))
}

/// Flushes the contents of an existing file to stable storage.
pub fn sync_file(path: &std::path::Path) -> io::Result<()> {
    // Flushing a handle on Windows needs write access; opening for write keeps the contents.
    let mut file = AdmittedFile::new(std::fs::OpenOptions::new().write(true).open(path)?)?;
    file.sync_all()
}

/// Makes a create, rename or hard link of `path` durable by syncing its directory.
/// Platforms without directory handles persist the entry with the file itself.
pub fn sync_parent_dir(path: &std::path::Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        File::open(parent)?.sync_all()?;
    }
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Opens a private regular advisory lock file without following symlinks on Unix.
pub fn open_lock_file(path: &Path) -> io::Result<File> {
    if path.symlink_metadata().is_ok_and(|meta| !meta.is_file()) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Lock entry must be a regular file",
        ));
    }
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        options.mode(0o600).custom_flags(libc::O_NOFOLLOW);
    }
    options.open(path)
}

/// Returns `true` when `path` still refers to the same underlying file object as `file`.
pub fn lock_entry_matches(file: &File, path: &Path) -> io::Result<bool> {
    #[cfg(unix)]
    {
        let opened = file.metadata()?;
        let linked = path.symlink_metadata()?;
        Ok(linked.is_file() && opened.ino() == linked.ino() && opened.dev() == linked.dev())
    }
    #[cfg(windows)]
    {
        if !path.symlink_metadata()?.is_file() {
            return Ok(false);
        }
        Ok(crate::windows_file::file_handle_identity(file)?
            == crate::windows_file::file_handle_identity(&File::open(path)?)?)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, path);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Advisory lock identity verification is unavailable",
        ))
    }
}

/// Sleeps briefly between retries for transient Windows filesystem sharing/delete-pending errors.
#[cfg(windows)]
pub fn windows_fs_retry_sleep(delay: std::time::Duration) {
    std::thread::sleep(delay);
}

/// Acquires an exclusive advisory lock on `lock_path`, retrying if another holder unlinked or
/// replaced the lock inode while waiting (or briefly held a Windows delete-pending handle).
pub fn acquire_inode_verified_lock(lock_path: &Path) -> io::Result<File> {
    #[cfg(windows)]
    let mut delete_pending_retries = 0u32;
    loop {
        let file = match open_lock_file(lock_path) {
            Ok(file) => file,
            #[cfg(windows)]
            Err(error)
                if error.kind() == io::ErrorKind::PermissionDenied
                    && delete_pending_retries < 250 =>
            {
                delete_pending_retries += 1;
                windows_fs_retry_sleep(std::time::Duration::from_millis(2));
                continue;
            }
            Err(error) => return Err(error),
        };
        file.lock()?;
        match lock_entry_matches(&file, lock_path) {
            Ok(true) => return Ok(file),
            Ok(false) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            #[cfg(windows)]
            Err(error)
                if error.kind() == io::ErrorKind::PermissionDenied
                    && delete_pending_retries < 250 =>
            {
                drop(file);
                delete_pending_retries += 1;
                windows_fs_retry_sleep(std::time::Duration::from_millis(2));
            }
            Err(error) => return Err(error),
        }
    }
}

/// Best-effort removal of `lock_path` only while holding a non-blocking exclusive lock on that
/// exact inode and after `should_remove()` confirms the protected resource is absent.
pub fn try_cleanup_lock_file(
    lock_path: &Path,
    should_remove: impl FnOnce() -> bool,
    remove_file: impl FnOnce(&Path) -> io::Result<()>,
) {
    if !should_remove() || lock_path.is_symlink() {
        return;
    }
    let Ok(lock) = OpenOptions::new().read(true).write(true).open(lock_path) else {
        return;
    };
    if lock.try_lock().is_err() {
        return;
    }
    if !lock_entry_matches(&lock, lock_path).unwrap_or(false) {
        return;
    }
    #[cfg(unix)]
    {
        let _ = remove_file(lock_path);
        drop(lock);
    }
    #[cfg(not(unix))]
    {
        drop(lock);
        if !lock_path.is_symlink() {
            let _ = remove_file(lock_path);
        }
    }
}

/// Sibling temporary file staged in the target's parent directory for atomic publication.
/// Dropping without publishing removes the temporary file without touching the destination.
pub struct AtomicSiblingFile {
    temp_path: PathBuf,
}

impl AtomicSiblingFile {
    /// Creates parent directories as needed and opens a unique exclusive sibling staging file
    /// next to `target`.
    pub fn create(target: &Path) -> io::Result<(File, Self)> {
        if let Some(parent) = target.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let temp_path = sibling_temp_path(target)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&temp_path)?;
        Ok((file, Self { temp_path }))
    }

    /// Publishes the staged file to `target` (replacing any existing file when `replace` is true,
    /// or failing with [`io::ErrorKind::AlreadyExists`] when `replace` is false) and syncs the
    /// parent directory. Rejects replacing a symlink target.
    pub fn publish(self, target: &Path, replace: bool) -> io::Result<()> {
        let device = Device::for_parent(target)?;
        let _permit = device
            .acquire(0)
            .map_err(|e| io::Error::other((*e).clone()))?;
        if let Ok(meta) = std::fs::symlink_metadata(target)
            && meta.file_type().is_symlink()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("Refusing to replace symlink '{}'", target.display()),
            ));
        }
        if replace {
            std::fs::rename(&self.temp_path, target)?;
        } else {
            if target.try_exists()? {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("Target '{}' already exists", target.display()),
                ));
            }
            std::fs::hard_link(&self.temp_path, target)?;
            let _ = std::fs::remove_file(&self.temp_path);
        }
        sync_parent_dir(target)
    }
}

impl Drop for AtomicSiblingFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.temp_path);
    }
}

/// Acquires a device slot for each actual file transfer, including BufWriter flushes.
pub struct AdmittedFile {
    file: File,
    device: Device,
}

impl AdmittedFile {
    pub fn create(path: &std::path::Path) -> io::Result<Self> {
        Self::create_with(path, false)
    }
    pub(crate) fn create_with(path: &std::path::Path, exclusive: bool) -> io::Result<Self> {
        let device = Device::for_parent(path)?;
        let _permit = device
            .acquire(0)
            .map_err(|e| io::Error::other((*e).clone()))?;
        Self::new(if exclusive {
            File::create_new(path)?
        } else {
            File::create(path)?
        })
    }
    pub fn read_file(path: &std::path::Path) -> io::Result<Vec<u8>> {
        let mut file = Self::open(path)?;
        let mut out = Vec::new();
        file.read_to_end(&mut out)?;
        Ok(out)
    }
    /// Writes `bytes` to `path` and flushes them to stable storage before returning.
    pub fn write_file(path: &std::path::Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
        let mut file = Self::create(path)?;
        file.write_all(bytes.as_ref())?;
        file.sync_all()
    }
    /// Durably replaces `path` with `bytes`. The data goes to a same-directory temporary
    /// file that is synced and renamed over `path`, so a reader or a crash observes
    /// either the previous file or all of `bytes`, never a truncated mix.
    pub fn replace_file(path: &std::path::Path, bytes: impl AsRef<[u8]>) -> io::Result<()> {
        let temp = sibling_temp_path(path)?;
        let published = Self::create_with(&temp, true).and_then(|mut file| {
            file.write_all(bytes.as_ref())?;
            file.sync_all()?;
            drop(file);
            let device = Device::for_parent(path)?;
            let _permit = device
                .acquire(0)
                .map_err(|e| io::Error::other((*e).clone()))?;
            std::fs::rename(&temp, path)
        });
        if let Err(error) = published {
            let _ = std::fs::remove_file(&temp);
            return Err(error);
        }
        sync_parent_dir(path)
    }
    /// Flushes the file's data and metadata to stable storage.
    pub(crate) fn sync_all(&mut self) -> io::Result<()> {
        let _permit = self
            .device
            .acquire(0)
            .map_err(|e| io::Error::other((*e).clone()))?;
        self.file.sync_all()
    }
    pub fn open(path: impl AsRef<std::path::Path>) -> io::Result<Self> {
        Self::new(
            File::open(path)
                .inspect_err(|e| crate::execution_log::resource_error("data_file", "open", e))?,
        )
    }

    pub fn open_in(io: &IoGlobalContext, path: impl AsRef<std::path::Path>) -> io::Result<Self> {
        Self::new_in(
            io,
            File::open(path)
                .inspect_err(|e| crate::execution_log::resource_error("data_file", "open", e))?,
        )
    }

    pub(crate) fn set_tenant(&mut self, tenant: &TenantTag) {
        self.device.tenant.clone_from(tenant);
    }

    pub fn with_device<T>(
        &mut self,
        bytes: usize,
        operation: impl FnOnce(&mut File) -> Result<T, IoError>,
    ) -> Result<T, IoError> {
        let _permit = self.device.acquire(bytes).map_err(|e| (*e).clone())?;
        operation(&mut self.file)
    }

    pub(crate) fn regular_file_version(&self) -> Option<(u64, u64)> {
        crate::object_store::local::regular_file_handle_version(&self.file)
    }

    pub fn metadata(&self) -> io::Result<Metadata> {
        self.file.metadata()
    }

    pub fn new(file: File) -> io::Result<Self> {
        let device = Device::for_file(&file.metadata()?);
        Ok(Self { file, device })
    }

    pub(crate) fn new_in(io: &IoGlobalContext, file: File) -> io::Result<Self> {
        let device = Device::for_file_in(io, &file.metadata()?);
        Ok(Self { file, device })
    }

    /// A spill file, whose I/O may use the device's reserved spill slots.
    pub(crate) fn new_spill(file: File) -> io::Result<Self> {
        let device = Device::for_spill_file(&file.metadata()?);
        Ok(Self { file, device })
    }
}

impl Write for AdmittedFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let _permit = self
            .device
            .acquire(bytes.len())
            .map_err(|e| io::Error::other((*e).clone()))?;
        self.file.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Read for AdmittedFile {
    fn read(&mut self, dst: &mut [u8]) -> io::Result<usize> {
        let _permit = self
            .device
            .acquire(dst.len())
            .map_err(|e| io::Error::other((*e).clone()))?;
        self.file.read(dst)
    }
}

impl Seek for AdmittedFile {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.file.seek(pos)
    }
}

pub(crate) mod test_internal {
    /// A strongly typed lease on the process-wide operator data pool (never the dedicated
    /// spill workspace) for memory retained by an I/O resource such as caches, prefetch
    /// buffers, or memory-backed (`tmpfs`/`ramfs`) spill pages.
    #[derive(Default)]
    pub struct IoMemoryCharge {
        pub(crate) budget: Option<goose_vector::ContainerMemory>,
        pub(crate) bytes: usize,
    }
}
pub use test_internal::IoMemoryCharge;

impl IoMemoryCharge {
    pub fn new(budget: Option<goose_vector::ContainerMemory>) -> Self {
        Self { budget, bytes: 0 }
    }

    pub fn memory(&self) -> Option<goose_vector::ContainerMemory> {
        self.budget.clone()
    }

    pub fn shrink_to(&mut self, bytes: usize) {
        if let Some(budget) = &self.budget {
            let release = self.bytes.saturating_sub(bytes);
            budget.release(release);
            self.bytes -= release;
        }
    }

    pub fn grow_to(&mut self, bytes: usize, owner: &str) -> exn::Result<(), crate::IoError> {
        if let Some(budget) = &self.budget {
            let delta = bytes.saturating_sub(self.bytes);
            budget
                .try_reserve(delta, owner)
                .map_err(crate::IoError::from_vector)?;
            self.bytes = self.bytes.max(bytes);
        }
        Ok(())
    }
}

impl Drop for IoMemoryCharge {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget.release(self.bytes);
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VolumeStatFs {
    pub available_bytes: u64,
    pub total_bytes: u64,
    pub available_inodes: Option<u64>,
    pub memory_backed: bool,
}

pub(crate) fn statfs_file(file: &std::fs::File) -> std::io::Result<Option<VolumeStatFs>> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        let mut stat = std::mem::MaybeUninit::<libc::statfs>::uninit();
        // SAFETY: file holds a live descriptor and stat is writable for this syscall.
        if unsafe { libc::fstatfs(std::os::fd::AsRawFd::as_raw_fd(file), stat.as_mut_ptr()) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        // SAFETY: fstatfs succeeded and initialized the structure.
        let stat = unsafe { stat.assume_init() };
        let block_size = u64::try_from(i128::from(stat.f_bsize).max(0)).unwrap_or(0);
        let available_bytes = u64::try_from(u128::from(stat.f_bavail))
            .unwrap_or(u64::MAX)
            .saturating_mul(block_size);
        let total_bytes = u64::try_from(u128::from(stat.f_blocks))
            .unwrap_or(u64::MAX)
            .saturating_mul(block_size);
        if total_bytes == 0 {
            return Ok(None);
        }
        let total_inodes = u64::try_from(u128::from(stat.f_files)).unwrap_or(u64::MAX);
        let available_inodes =
            (total_inodes > 0).then(|| u64::try_from(u128::from(stat.f_ffree)).unwrap_or(u64::MAX));
        #[cfg(target_os = "linux")]
        let memory_backed = {
            const TMPFS_MAGIC: i128 = 0x0102_1994; // linux/magic.h
            const RAMFS_MAGIC: i128 = 0x8584_58f6; // linux/magic.h
            // glibc defines `statfs.f_type` as signed while musl defines it as unsigned.
            let magic = i128::from(stat.f_type);
            magic == TMPFS_MAGIC || magic == RAMFS_MAGIC
        };
        #[cfg(target_os = "macos")]
        let memory_backed = false;
        Ok(Some(VolumeStatFs {
            available_bytes,
            total_bytes,
            available_inodes,
            memory_backed,
        }))
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        let _ = file;
        Ok(None)
    }
}

pub(crate) fn memory_backed(file: &std::fs::File) -> std::io::Result<bool> {
    Ok(statfs_file(file)?.is_some_and(|s| s.memory_backed))
}
