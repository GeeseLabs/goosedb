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
use std::collections::HashMap;
use std::fs::File;
use std::future::Future;
use std::io::Read;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use bytes::Bytes;
use cache2::Cache;
use cache2::CacheConfig;
use cache2::Error as CacheError;
use cache2::ErrorKind as CacheErrorKind;
use cache2::FillControlOptions;
use cache2::FillLimits;
use cache2::L1EvictionPolicy;
use cache2::ReadAdmission;
use cache2::RuntimeOptions;
use cache2::StorageOptions;
use fastant::Instant;
use goose_ir::ErrorCode;
use parking_lot::Mutex;
use refill::ScanRefill;
use serde::Deserialize;
use serde::Serialize;

use crate::BoxFuture;
use crate::ByteRange;
use crate::CoalesceOptions;
use crate::ObjectStore;
use crate::ObjectStoreMetrics;
use crate::error::IoError;
use crate::io_runtime;
use crate::object_store::JoinAllResults;
use crate::object_store::ObjectReadMetadata;
use crate::object_store::prepare_coalesced_requests;
use crate::object_store::reassemble_span_into_outputs;
use crate::object_store::verify_pinned_metadata;
use crate::object_store::verify_pinned_ranges;
use crate::spill::governor::SpillCapacityPolicy;
use crate::spill::volume::OsVolumeProbe;
use crate::spill::volume::SpillVolumeProbe;
use crate::spill::volume::SpillVolumeSnapshot;

mod instance_storage;
pub(crate) mod origins;
pub(crate) mod refill;
mod suffix;

/// cache2 packs a Region id into 20 bits of every index location.
pub(crate) const MAX_CACHE_REGIONS: u64 = 1 << 20;
/// cache2 packs Region offsets as 20 bits of 32-byte units, so a Region holds at most 32 MiB.
pub(crate) const MAX_REGION_BYTES: u64 = 32 << 20;
/// Sizing target, not a limit: larger caches grow their Regions instead of their Region
/// count until Regions reach [`MAX_REGION_BYTES`]. cache2 charges managed memory and recovery
/// metadata per Region, and a larger Region is a longer sequential write.
pub(crate) const TARGET_CACHE_REGIONS: u64 = 1 << 16;
/// The metadata tier holds footers and indexes, a small fraction of the scanned bytes.
pub(crate) const MAX_HOT_DISK_BYTES: u64 = 16 << 30;
pub(crate) const MIN_HOT_DISK_BYTES: u64 = 3 << 20;
/// Host threads served by each append shard, and the most shards a tier uses.
const THREADS_PER_APPEND_SHARD: usize = 16;
pub(crate) const MAX_APPEND_SHARDS: u32 = 8;
/// Each append shard keeps an Active Region. Leave most Regions available for eviction.
pub(crate) const REGIONS_PER_APPEND_SHARD: u64 = 8;
/// Background fill pacing for each append shard.
pub(crate) const FILL_BYTES_PER_SECOND_PER_SHARD: u64 = 1 << 30;
const FILL_RECORDS_PER_SECOND_PER_SHARD: u32 = 100_000;

/// The preferred Region size for `disk_bytes`: the smallest power of two of at least two
/// blocks and 1 MiB that keeps the Region count at or below [`TARGET_CACHE_REGIONS`], or
/// [`MAX_REGION_BYTES`] for larger budgets.
pub(crate) fn region_bytes(disk_bytes: u64, block: u64) -> u64 {
    let mut region = (block * 2).max(1 << 20);
    while region < MAX_REGION_BYTES && disk_bytes / region > TARGET_CACHE_REGIONS {
        region *= 2;
    }
    region
}

pub(crate) fn is_transient_cache_error(kind: CacheErrorKind) -> bool {
    matches!(
        kind,
        CacheErrorKind::Overloaded | CacheErrorKind::Busy | CacheErrorKind::ResourceExhausted
    )
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum CacheHint {
    HotMetadata,
    ScanColumn,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheSettings {
    pub cache_dir: Option<PathBuf>,
    /// Whether [`Self::detect_cache_dir`] chose `cache_dir`. Volume-based sizing then leaves
    /// more of the volume free, because nobody dedicated it to the cache.
    #[serde(skip)]
    pub cache_dir_detected: bool,
    /// Absolute byte budget, [`Self::AUTO_DISK_BYTES`] for volume-based sizing, or zero for no
    /// disk cache in any directory.
    pub cache_disk_bytes: u64,
    pub cache_memory_bytes: usize,
    pub cache_l1_bytes: usize,
    pub cache_block_bytes: usize,
}
impl Default for CacheSettings {
    fn default() -> Self {
        Self::for_container(goose_ir::GlobalContext::current().memory_capacity_bytes())
    }
}
impl CacheSettings {
    /// Resolve the disk budget when the directory is known. This reserved value
    /// also gives clients without a volume probe a finite budget just below 4 GiB.
    pub const AUTO_DISK_BYTES: u64 = u32::MAX as u64;

    pub(crate) fn for_container(limit: Option<usize>) -> Self {
        // Below 256 MiB allow the two tiers enough room for their worker stacks.
        let memory = limit.map_or(256 << 20, |n| (n / 8).max((n / 4).min(32 << 20)));
        let mut settings = Self {
            cache_dir: None,
            cache_dir_detected: false,
            cache_disk_bytes: Self::AUTO_DISK_BYTES,
            cache_memory_bytes: memory,
            cache_l1_bytes: memory / 8,
            // L1 entries include key and allocation overhead under a 256 KiB cap.
            cache_block_bytes: 128 << 10,
        };
        // In a tiny container even one worker per cache I/O queue may not fit.
        // Keep ordinary scans available without installing the optional object cache.
        if memory < 32 << 20 && settings.configs().is_err() {
            settings.set_memory_budget(0);
        }
        settings
    }
}
impl CacheSettings {
    /// Derives the optional cache path for a scratch directory. A RAM-backed
    /// scratch volume already shares capacity with query memory and spill files.
    pub fn implicit_cache_dir(scratch: &Path) -> Option<PathBuf> {
        #[cfg(target_os = "linux")]
        for parent in scratch.ancestors() {
            let parent = if parent.as_os_str().is_empty() {
                Path::new(".")
            } else {
                parent
            };
            match File::open(parent) {
                Ok(file) => {
                    return (!crate::memory::memory_backed(&file).ok()?)
                        .then(|| scratch.join("cache"));
                }
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return None,
            }
        }
        Some(scratch.join("cache"))
    }

    /// Uses `goose-cache` on the largest mounted instance storage volume, if this process can
    /// write to one. Does nothing when a directory is already set or the cache is disabled, so
    /// an explicit choice always wins. Returns whether it chose a directory.
    pub fn detect_cache_dir(&mut self) -> bool {
        self.detect_cache_dir_with(&OsVolumeProbe)
    }

    /// [`Self::detect_cache_dir`] with volume capacities from `probe`.
    pub fn detect_cache_dir_with(&mut self, probe: &dyn SpillVolumeProbe) -> bool {
        if self.cache_dir.is_some() || self.disabled() {
            return false;
        }
        self.cache_dir = instance_storage::detect(probe);
        self.cache_dir_detected = self.cache_dir.is_some();
        self.cache_dir_detected
    }

    /// Whether the settings ask for no object cache, whatever directory is available.
    pub fn disabled(&self) -> bool {
        self.cache_disk_bytes == 0 || self.cache_memory_bytes == 0
    }

    /// The disk budget that volume-based sizing starts from: half the free space beyond the
    /// spill reserve, within 70% of the volume. A detected volume contributes at most a
    /// quarter of its capacity.
    pub fn volume_disk_bytes(&self, volume: &SpillVolumeSnapshot) -> u64 {
        let reserve = SpillCapacityPolicy::default().reserve_headroom(volume);
        let usable = volume.available_bytes.saturating_sub(reserve);
        let mut disk = (usable / 2).min(volume.total_bytes / 10 * 7);
        if self.cache_dir_detected {
            disk = disk.min(volume.total_bytes / 4);
        }
        if volume.memory_backed {
            disk = disk.min(self.cache_memory_bytes as u64);
        }
        // Keep the warm layout stable across small changes in available space.
        let quantum = (disk / 32).next_power_of_two();
        disk / quantum * quantum
    }

    /// Size the metadata L1 within the requested total cache budget.
    pub fn set_memory_budget(&mut self, bytes: usize) {
        self.cache_memory_bytes = bytes;
        self.cache_l1_bytes = bytes / 8;
    }

    pub fn validate(&self) -> exn::Result<(), IoError> {
        if self.cache_disk_bytes == 0 || (self.cache_memory_bytes == 0 && self.cache_l1_bytes == 0)
        {
            return Ok(());
        }
        self.configs().map(drop)
    }

    pub(crate) fn configs(&self) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        self.configs_for(goose_ir::GlobalContext::current().available_parallelism())
    }

    pub(crate) fn configs_for(
        &self,
        parallelism: usize,
    ) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        self.configs_at(self.cache_dir.as_deref(), parallelism)
    }

    fn configs_at(
        &self,
        dir: Option<&Path>,
        parallelism: usize,
    ) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        if self.cache_disk_bytes != Self::AUTO_DISK_BYTES {
            return self.tier_configs(parallelism);
        }
        let volume = dir
            .map(|path| OsVolumeProbe.snapshot(path))
            .transpose()?
            .flatten();
        self.auto_configs(volume, parallelism)
    }

    pub(crate) fn auto_configs(
        &self,
        volume: Option<SpillVolumeSnapshot>,
        parallelism: usize,
    ) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        let mut settings = self.clone();
        if let Some(volume) = volume {
            settings.cache_disk_bytes = self.volume_disk_bytes(&volume);
        }
        // Large volumes can require more index memory than a small container
        // owns. Reduce only the automatic disk allocation until both tiers fit.
        loop {
            match settings.tier_configs(parallelism) {
                Err(_) if settings.cache_disk_bytes > MIN_HOT_DISK_BYTES * 2 => {
                    settings.cache_disk_bytes /= 2;
                }
                result => return result,
            }
        }
    }

    fn tier_configs(&self, parallelism: usize) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        // Keep the full metadata L1 and give scans a separate S3-FIFO within
        // their own memory limit. Leave room for region buffers on small hosts.
        let overhead = self
            .cache_memory_bytes
            .checked_sub(self.cache_l1_bytes)
            .ok_or_else(|| IoError::transport("L1 exceeds memory budget"))?;
        let hot_disk = (self.cache_disk_bytes / 8).clamp(MIN_HOT_DISK_BYTES, MAX_HOT_DISK_BYTES);
        let hot_page = self.cache_block_bytes.min(128 << 10);
        let hot = Self {
            cache_block_bytes: hot_page,
            cache_disk_bytes: hot_disk,
            cache_memory_bytes: self.cache_l1_bytes + overhead / 2,
            ..self.clone()
        };
        let scan_memory = overhead - overhead / 2;
        let scan_l1 = (scan_memory / 8).min(self.cache_l1_bytes);
        let scan = Self {
            cache_disk_bytes: self
                .cache_disk_bytes
                .checked_sub(hot_disk)
                .ok_or_else(|| IoError::transport("Disk budget too small for cache regions"))?,
            cache_memory_bytes: scan_memory,
            // The 256 KiB entry limit includes the key and metadata.
            cache_l1_bytes: if self.cache_block_bytes <= 128 << 10
                && scan_l1 >= self.cache_block_bytes.saturating_mul(2)
            {
                scan_l1
            } else {
                0
            },
            ..self.clone()
        };
        Ok((
            hot.config(Duration::from_millis(200), parallelism)?,
            scan.config(Duration::from_secs(1), parallelism)?,
        ))
    }
    /// Builds the tier with the Region size from [`region_bytes`]. Each append shard holds
    /// two Region buffers and each reclaimer one, so when that topology does not fit the
    /// memory budget, smaller Regions are tried down to two blocks, below the preferred
    /// 1 MiB minimum.
    pub(crate) fn config(
        &self,
        read_wait: Duration,
        parallelism: usize,
    ) -> exn::Result<CacheConfig, IoError> {
        let block = self.cache_block_bytes;
        if !block.is_power_of_two() || !(4096..=(16 << 20)).contains(&block) {
            return Err(exn::Exn::new(IoError::transport(
                "Cache block size must be a power of two between 4 KiB and 16 MiB",
            )));
        }
        let smallest = block as u64 * 2;
        let mut region = region_bytes(self.cache_disk_bytes, block as u64);
        loop {
            match self.config_with_region(read_wait, parallelism, region) {
                Err(_) if region > smallest => region /= 2,
                result => return result,
            }
        }
    }

    pub(crate) fn config_with_region(
        &self,
        read_wait: Duration,
        parallelism: usize,
        region: u64,
    ) -> exn::Result<CacheConfig, IoError> {
        let block = self.cache_block_bytes;
        let regions = (self.cache_disk_bytes / region).min(MAX_CACHE_REGIONS);
        if regions < 3 {
            return Err(exn::Exn::new(IoError::transport(
                "Disk budget cannot hold two cache regions and a recovery image",
            )));
        }
        // The recovery index grows with entry count. Reserve its actual peak
        // instead of assuming a constant amount of free space on large volumes.
        let mut count = regions - 1;
        let layout = loop {
            let mut storage = StorageOptions::new(count * region);
            storage.region_size_bytes = region;
            storage.expected_entries = Some(
                usize::try_from(storage.capacity_bytes / block as u64)
                    .map_err(|_| IoError::transport("Cache disk budget too large"))?,
            );
            let layout = storage
                .build()
                .map_err(|e| IoError::transport(e.to_string()))?;
            if layout.peak_disk_bytes() <= self.cache_disk_bytes {
                break layout;
            }
            let excess = layout.peak_disk_bytes() - self.cache_disk_bytes;
            count = count.saturating_sub(excess.div_ceil(region));
            if count < 2 {
                return Err(exn::Exn::new(IoError::transport(
                    "Disk budget cannot fit the cache recovery index",
                )));
            }
        };
        let mut runtime = RuntimeOptions::default();
        runtime.managed_memory_limit_bytes = self.cache_memory_bytes;
        runtime.l1_capacity_bytes = self.cache_l1_bytes;
        // Many-core hosts append through several shards, each with its own Active Region
        // and writer, and read through more device workers.
        let shard_room = u32::try_from(count / REGIONS_PER_APPEND_SHARD).unwrap_or(u32::MAX);
        let mut shards = u32::try_from(parallelism / THREADS_PER_APPEND_SHARD)
            .unwrap_or(MAX_APPEND_SHARDS)
            .min(MAX_APPEND_SHARDS)
            .min(shard_room)
            .max(1);
        let mut io = cache2::PosixIoOptions::default();
        // Budget at least 16 MiB of managed tier memory per read worker.
        io.read_workers = parallelism
            .div_ceil(4)
            .min(self.cache_memory_bytes / (16 << 20))
            .max(1);
        io.write_workers = io.write_workers.min(parallelism).max(shards as usize);
        // Each shard must be able to admit a whole metadata block plus its key.
        runtime.l1_shards = (self.cache_l1_bytes / (2 * block)).clamp(1, 32);
        // Wait for a resident L2 page when concurrent readers occupy the device.
        runtime.read_admission = ReadAdmission::Wait {
            timeout: read_wait,
            max_waiters: Some(1024),
        };
        runtime.l1_eviction_policy = L1EvictionPolicy::S3Fifo;
        runtime.stats.activity_counters = true;
        // Each append shard needs two Region buffers, and each worker a stack. Halve the
        // shards, then the workers, until the topology fits the tier's memory budget.
        loop {
            runtime.append_shards = shards;
            runtime.io_engine = cache2::IoEngineOptions::Posix(io);
            runtime.fill_control = FillControlOptions::Adaptive(FillLimits::new(
                FILL_BYTES_PER_SECOND_PER_SHARD * u64::from(shards),
                FILL_RECORDS_PER_SECOND_PER_SHARD * shards,
            ));
            match CacheConfig::new(layout.clone(), runtime.clone()) {
                Ok(config) => return Ok(config),
                Err(_) if shards > 1 => shards = shards.div_ceil(2),
                Err(_) if io.read_workers > 1 || io.write_workers > 1 => {
                    io.read_workers = io.read_workers.div_ceil(2);
                    io.write_workers = io.write_workers.div_ceil(2);
                }
                Err(error) => {
                    exn::bail!(IoError::transport(format!("Cache configuration: {error}")));
                }
            }
        }
    }
}
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct CacheStats {
    pub l1_hits: u64,
    pub l2_hits: u64,
    pub l2_misses: u64,
    pub l2_read_overloads: u64,
    /// Logical backing-store reads started after a metadata L2 admission rejection.
    pub metadata_read_admission_fallbacks: u64,
    /// Logical backing-store reads started after a scan L2 admission rejection.
    pub scan_read_admission_fallbacks: u64,
    pub l2_read_busy_misses: u64,
    pub l2_read_memory_misses: u64,
    pub write_rejections: u64,
    pub bypasses: u64,
    pub managed_memory_bytes: usize,
    pub managed_memory_limit_bytes: usize,
    pub peak_disk_bytes: u64,
    pub startup_mode: String,
    pub inner_get_requests: u64,
    pub inner_bytes_transferred: u64,
    /// Non-transient disk/cache errors observed across open, get, put, and drain.
    pub disk_errors: u64,
    /// Number of times the disk-error circuit breaker tripped open.
    pub circuit_breaker_trips: u64,
    /// Whether the disk-error circuit breaker is currently open (bypassing cache to origin).
    pub circuit_breaker_open: bool,
    /// Whether cache fills are currently suspended by spill pressure governance.
    pub fills_suspended: bool,
}

#[derive(Default)]
pub struct LocalFileStore {
    pub(crate) metrics: ObjectStoreMetrics,
    local_policy: crate::LocalPathPolicy,
    handles: Mutex<HashMap<PathBuf, (u64, crate::PreadFile)>>,
}

impl LocalFileStore {
    pub fn with_policy(local_policy: crate::LocalPathPolicy) -> Self {
        Self {
            local_policy,
            ..Self::default()
        }
    }

    fn checked_path(&self, key: &str) -> exn::Result<PathBuf, IoError> {
        let path = crate::local_path_from_location(key)?;
        self.local_policy.check_path(&path)?;
        Ok(path)
    }

    fn open_pread(&self, path: &Path) -> exn::Result<crate::PreadFile, IoError> {
        let (_, ver) = file_version(path)?;
        {
            let guard = self.handles.lock();
            if let Some((cached_ver, pread)) = guard.get(path)
                && *cached_ver == ver
            {
                return Ok(pread.clone());
            }
        }
        let pread = crate::PreadFile::open(path)?;
        let mut guard = self.handles.lock();
        if guard.len() >= 256 && !guard.contains_key(path) {
            guard.clear();
        }
        guard.insert(path.to_owned(), (ver, pread.clone()));
        Ok(pread)
    }
}

pub fn file_version(path: &Path) -> exn::Result<(u64, u64), IoError> {
    #[cfg(windows)]
    {
        let file = crate::windows_file::open_metadata_handle(path)
            .map_err(|e| crate::local_access_error(path, e))?;
        file_handle_version_for_path(path, &file)
    }
    #[cfg(not(windows))]
    {
        let m = std::fs::metadata(path).map_err(|e| crate::local_access_error(path, e))?;
        metadata_version(&m)
    }
}

pub(crate) fn file_handle_version_for_path(
    path: &Path,
    file: &File,
) -> exn::Result<(u64, u64), IoError> {
    let m = file
        .metadata()
        .map_err(|e| crate::local_access_error(path, e))?;
    metadata_version_inner(
        &m,
        #[cfg(windows)]
        file,
        #[cfg(windows)]
        Some(path),
    )
}

pub(crate) fn file_handle_version(file: &File) -> exn::Result<(u64, u64), IoError> {
    let m = file
        .metadata()
        .map_err(|e| IoError::transport(e.to_string()))?;
    metadata_version_inner(
        &m,
        #[cfg(windows)]
        file,
        #[cfg(windows)]
        None,
    )
}

// Keep the regular-file check and the Unix snapshot on the same stat.
pub(crate) fn regular_file_version(path: &Path) -> Option<(u64, u64)> {
    #[cfg(windows)]
    {
        regular_file_handle_version(&crate::windows_file::open_metadata_handle(path).ok()?)
    }
    #[cfg(not(windows))]
    {
        let m = std::fs::metadata(path).ok()?;
        m.is_file().then(|| metadata_version(&m).ok()).flatten()
    }
}

pub(crate) fn regular_file_handle_version(file: &File) -> Option<(u64, u64)> {
    let m = file.metadata().ok()?;
    if !m.is_file() {
        return None;
    }
    metadata_version(
        &m,
        #[cfg(windows)]
        file,
    )
    .ok()
}

pub(crate) fn metadata_version(
    m: &std::fs::Metadata,
    #[cfg(windows)] file: &File,
) -> exn::Result<(u64, u64), IoError> {
    metadata_version_inner(
        m,
        #[cfg(windows)]
        file,
        #[cfg(windows)]
        None,
    )
}

fn metadata_version_inner(
    m: &std::fs::Metadata,
    #[cfg(windows)] file: &File,
    #[cfg(windows)] path: Option<&Path>,
) -> exn::Result<(u64, u64), IoError> {
    let mut hash = goose_ir::hash::Xxh3_64::new();
    hash.update(&m.len().to_le_bytes());
    let modified = m
        .modified()
        .map_err(|e| IoError::transport(e.to_string()))?;
    let ns = modified
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| IoError::transport("Unsupported file modification timestamp"))?
        .as_nanos();
    hash.update(&ns.to_le_bytes());
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        hash.update(&m.dev().to_le_bytes());
        hash.update(&m.ino().to_le_bytes());
        hash.update(&m.ctime().to_le_bytes());
        hash.update(&m.ctime_nsec().to_le_bytes());
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        let id = crate::windows_file::file_handle_identity(file).map_err(|e| match path {
            Some(path) => crate::local_access_error(path, e),
            None => IoError::transport(e.to_string()),
        })?;
        hash.update(&m.creation_time().to_le_bytes());
        hash.update(&m.last_write_time().to_le_bytes());
        id.update_hash(&mut hash);
    }
    Ok((m.len(), hash.digest()))
}

impl ObjectStore for LocalFileStore {
    fn schedules_reads(&self) -> bool {
        true
    }

    fn supports_local_replay(&self) -> bool {
        true
    }

    fn authorize_read(&self, key: &str) -> exn::Result<(), IoError> {
        self.checked_path(key).map(|_| ())
    }

    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            file_version(&path).map(Some)
        })
    }
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            Ok(file_version(&path)?.0)
        })
    }
    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            let (length, version) = file_version(&path)?;
            Ok(ObjectReadMetadata {
                length,
                version: Some(version),
            })
        })
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            let pread = self.open_pread(&path)?;
            let t0 = fastant::Instant::now();
            let data = crate::object_store::spawn_blocking_io(move || {
                pread
                    .read_column_chunk(start, len)
                    .map(|slice| slice.data().clone())
            })
            .await
            .map_err(|e| IoError::transport(e.to_string()))??;
            self.metrics
                .bytes_requested
                .fetch_add(len as u64, Ordering::Relaxed);
            self.metrics.record_timed_get(len, t0);
            Ok(data)
        })
    }

    fn get_ranges_pinned_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        _hint: CacheHint,
        expected: ObjectReadMetadata,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(async move {
            let path = self.checked_path(key)?;
            verify_pinned_ranges(ranges, expected)?;
            let as_metadata = |(length, version)| ObjectReadMetadata {
                length,
                version: Some(version),
            };
            verify_pinned_metadata(file_version(&path).map(as_metadata), expected)?;
            let pread = match self.open_pread(&path) {
                Err(error) if error.code == ErrorCode::TableNotFound => {
                    exn::bail!(IoError::cas_conflict(
                        "Object disappeared during a pinned read"
                    ));
                }
                result => result?,
            };
            let fd_metadata = || pread.version().map(as_metadata);
            verify_pinned_metadata(fd_metadata(), expected)?;
            let Some(plan) = prepare_coalesced_requests(ranges, opts, Some(&self.metrics), true)?
            else {
                return Ok(vec![Bytes::new(); ranges.len()]);
            };
            let reader = pread.clone();
            let count = ranges.len();
            let t0 = fastant::Instant::now();
            let result =
                crate::object_store::spawn_blocking_io(move || -> exn::Result<_, IoError> {
                    let mut stripes = vec![Vec::new(); plan.spans.len()];
                    let mut transferred = 0;
                    let requests = plan.requests.len();
                    for (span, _, start, len) in plan.requests {
                        let bytes = reader.read_column_chunk(start, len)?.data().clone();
                        stripes[span].push((start, bytes));
                        transferred += len as u64;
                    }
                    let mut outputs = vec![Bytes::new(); count];
                    for (span, stripes) in plan.spans.iter().zip(&stripes) {
                        reassemble_span_into_outputs(span, stripes, &mut outputs)?;
                    }
                    Ok((outputs, transferred, requests))
                })
                .await
                .map_err(|e| IoError::transport(e.to_string()))?;
            let elapsed_ns = t0.elapsed().as_nanos() as u64;
            verify_pinned_metadata(fd_metadata(), expected)?;
            verify_pinned_metadata(file_version(&path).map(as_metadata), expected)?;
            let (outputs, transferred, requests) = result?;
            self.metrics
                .get_requests
                .fetch_add(requests as u64, Ordering::Relaxed);
            self.metrics
                .bytes_transferred
                .fetch_add(transferred, Ordering::Relaxed);
            self.metrics
                .io_wait_ns
                .fetch_add(elapsed_ns, Ordering::Relaxed);
            Ok(outputs)
        })
    }
    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        Some(&self.metrics)
    }
}
pub(crate) mod test_internal {
    use super::*;

    pub struct Flight {
        pub ready: ManualResetEvent,
        // Byte offset within the block. A non-admitting scan can return a partial block.
        pub result: OnceLock<Result<(usize, Bytes), IoError>>,
    }

    pub type Flights = Mutex<HashMap<Vec<u8>, Arc<Flight>>>;

    pub struct Leader {
        pub key: Vec<u8>,
        pub flight: Arc<Flight>,
        pub table: Arc<Flights>,
    }

    #[derive(Hash, PartialEq, Eq)]
    pub struct LeaseKey {
        // Keep the location for prefix invalidation without retaining signed query strings.
        pub location: String,
        pub identity: [u8; 32],
    }

    pub struct VersionLease {
        pub published: Instant,
        pub ttl: Duration,
        pub metadata: ObjectReadMetadata,
    }

    pub struct LazyTier {
        pub(super) read_admission_fallbacks: AtomicU64,
        pub(super) path: PathBuf,
        pub config: CacheConfig,
        pub(super) persisted: asyncband::once::OnceCell<bool>,
        pub(super) device: OnceLock<crate::local_io::Device>,
        pub opened: OnceLock<(Cache, crate::memory::IoMemoryCharge)>,
        pub opening: Arc<asyncband::mutex::Mutex<()>>,
        pub(super) closed: AtomicBool,
    }

    #[derive(Clone, Copy)]
    pub enum RefillMode {
        Bypass,
        Optional,
        WorkingSet,
    }
}
pub(crate) use test_internal::Flight;
pub(crate) use test_internal::Flights;
pub(crate) use test_internal::LazyTier;
pub(crate) use test_internal::Leader;
pub(crate) use test_internal::LeaseKey;
pub(crate) use test_internal::RefillMode;
pub(crate) use test_internal::VersionLease;

impl Leader {
    pub fn finish(&self, result: Result<Bytes, IoError>) {
        self.finish_at(0, result);
    }
    pub fn finish_at(&self, offset: usize, result: Result<Bytes, IoError>) {
        let _ = self.flight.result.set(result.map(|bytes| (offset, bytes)));
        self.flight.ready.set();
    }
}
impl Drop for Leader {
    fn drop(&mut self) {
        if self.flight.result.get().is_none() {
            self.finish(Err(IoError::new(
                ErrorCode::Cancelled,
                "Concurrent object-cache fill was cancelled",
            )));
        }
        self.table.lock().remove(&self.key);
    }
}
/// Upper bound on cached version leases. Each lease costs roughly a path plus 64 bytes, so the
/// cap keeps the map near a few MiB while covering tables with tens of thousands of files.
const MAX_VERSION_LEASES: usize = 32_768;
const MAX_LEASE_PATH_BYTES: usize = 4096;

struct LeaseProbe {
    key: LeaseKey,
    ttl: Duration,
    sampled: Instant,
    generation: u64,
}

/// Drops the older half of live leases so a working set larger than the cap keeps reusing its
/// newer half instead of losing every lease at once.
pub(crate) fn evict_oldest_half(entries: &mut HashMap<LeaseKey, VersionLease>) {
    let mut published: Vec<Instant> = entries.values().map(|lease| lease.published).collect();
    let evict = published.len() / 2;
    if evict == 0 {
        return;
    }
    let cutoff = *published.select_nth_unstable(evict - 1).1;
    let older = published.iter().filter(|at| **at < cutoff).count();
    // Leases published at the cutoff fill the remainder so exactly `evict` entries go.
    let mut ties = evict - older;
    entries.retain(|_, lease| {
        if lease.published < cutoff {
            return false;
        }
        if lease.published == cutoff && ties > 0 {
            ties -= 1;
            return false;
        }
        true
    });
}

#[derive(Default)]
struct VersionLeases {
    entries: HashMap<LeaseKey, VersionLease>,
    generation: u64,
}

fn invalidation_location(key: &str) -> String {
    if crate::is_remote_uri(key) {
        let uri = crate::canonicalize_remote_uri(key).unwrap_or_else(|_| key.to_owned());
        crate::redact_uri(&uri)
    } else {
        key.to_owned()
    }
}

impl LazyTier {
    pub fn new(path: PathBuf, config: CacheConfig) -> Self {
        Self {
            read_admission_fallbacks: AtomicU64::new(0),
            path,
            config,
            persisted: Default::default(),
            device: OnceLock::new(),
            opened: OnceLock::new(),
            opening: Arc::default(),
            closed: AtomicBool::new(false),
        }
    }

    pub async fn open(self: &Arc<Self>) -> exn::Result<&Cache, IoError> {
        if self.closed.load(Ordering::Acquire) {
            exn::bail!(IoError::transport("Object cache tier is closed"));
        }
        if let Some((cache, _)) = self.opened.get() {
            return Ok(cache);
        }
        let opening = self.opening.clone().lock_owned().await;
        if self.closed.load(Ordering::Acquire) {
            exn::bail!(IoError::transport("Object cache tier is closed"));
        }
        if let Some((cache, _)) = self.opened.get() {
            return Ok(cache);
        }

        let mut dirs = std::fs::DirBuilder::new();
        dirs.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dirs.mode(0o700);
        }
        let parent = self
            .path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        dirs.create(parent)
            .map_err(|error| crate::local_access_error(parent, error))?;
        let metadata =
            std::fs::metadata(parent).map_err(|e| crate::local_access_error(parent, e))?;
        let device = self
            .device
            .get_or_init(|| crate::local_io::Device::for_file(&metadata))
            .clone();
        let budget = goose_vector::ContainerMemory::current();
        let mut bytes = self.config.runtime().managed_memory_limit_bytes;
        if budget.is_some() {
            let dir = File::open(parent).map_err(|e| crate::local_access_error(parent, e))?;
            if crate::memory::memory_backed(&dir)
                .map_err(|e| crate::local_access_error(parent, e))?
            {
                bytes = bytes.saturating_add(
                    usize::try_from(self.config.storage().peak_disk_bytes()).unwrap_or(usize::MAX),
                );
            }
        }
        let mut charge = crate::memory::IoMemoryCharge::new(budget);
        charge.grow_to(bytes, "Object cache")?;
        // A cancelled read may drop its waiter while cache recovery is doing blocking I/O.
        // The task owns the lock through publication so a retry cannot race that recovery.
        let tier = Arc::clone(self);
        crate::object_store::spawn_io(async move {
            let _opening = opening;
            let _permit = device.acquire_async(0).await?;
            let cache = open_cache(tier.path.clone(), tier.config.clone()).await?;
            tier.opened.get_or_init(|| (cache, charge));
            Ok::<_, exn::Exn<IoError>>(())
        })
        .await
        .map_err(|error| IoError::transport(error.to_string()))??;
        Ok(&self.opened.get().expect("completed cache open").0)
    }

    pub async fn close_warm(&self) -> exn::Result<(), IoError> {
        let _opening = self.opening.lock().await;
        self.closed.store(true, Ordering::Release);
        if let Some((cache, _)) = self.opened.get() {
            let _permit = self
                .device
                .get()
                .expect("open cache device")
                .acquire_async(0)
                .await?;
            cache
                .close_warm()
                .await
                .map_err(|error| IoError::transport(error.to_string()))?;
        }
        Ok(())
    }
}

// Scope only the synchronous construction of the scan. Its bound cache view
// travels with the source into demand, lookahead and late column reads.
pub(crate) mod replay_internal {
    tokio::task_local! { pub static REPLAY_SOURCE: (); }
}
pub(crate) use replay_internal::REPLAY_SOURCE;

const DEFAULT_CIRCUIT_BREAKER_THRESHOLD: u32 = 3;
const DEFAULT_CIRCUIT_BREAKER_COOLDOWN: Duration = Duration::from_secs(30);

struct CircuitBreakerState {
    consecutive_failures: u32,
    open_until_ns: u64,
    next_probe_epoch: u64,
    active_probe_epoch: Option<u64>,
}

pub(crate) struct CacheCircuitBreaker {
    threshold: u32,
    cooldown: Duration,
    state: Mutex<CircuitBreakerState>,
    probing: AtomicBool,
    disk_errors: AtomicU64,
    trips: AtomicU64,
}

pub(crate) struct CircuitBreakerPermit<'a> {
    breaker: Option<&'a CacheCircuitBreaker>,
    epoch: u64,
}

impl Drop for CircuitBreakerPermit<'_> {
    fn drop(&mut self) {
        if let Some(breaker) = self.breaker {
            let mut state = breaker.state.lock();
            if state.active_probe_epoch == Some(self.epoch) {
                state.active_probe_epoch = None;
                breaker.probing.store(false, Ordering::Release);
            }
        }
    }
}

impl CacheCircuitBreaker {
    pub(crate) fn new(threshold: u32, cooldown: Duration) -> Self {
        Self {
            threshold: threshold.max(1),
            cooldown,
            state: Mutex::new(CircuitBreakerState {
                consecutive_failures: 0,
                open_until_ns: 0,
                next_probe_epoch: 0,
                active_probe_epoch: None,
            }),
            probing: AtomicBool::new(false),
            disk_errors: AtomicU64::new(0),
            trips: AtomicU64::new(0),
        }
    }

    pub(crate) fn is_open(&self) -> bool {
        let open_until_ns = self.state.lock().open_until_ns;
        if open_until_ns == 0 {
            return false;
        }
        goose_ir::GlobalContext::current().monotonic_ns() < open_until_ns
    }

    /// Attempts to enter the local cache tier.
    ///
    /// - When closed: returns a zero-cost permit immediately.
    /// - When open within cooldown: returns `None` (bypass to origin).
    /// - When cooldown has elapsed (half-open): allows exactly one probe at a time via `probing:
    ///   AtomicBool`, bypassing all concurrent callers until that probe succeeds or re-opens the
    ///   breaker.
    pub(crate) fn try_enter(&self) -> Option<CircuitBreakerPermit<'_>> {
        let mut state = self.state.lock();
        if state.open_until_ns == 0 {
            return Some(CircuitBreakerPermit {
                breaker: None,
                epoch: 0,
            });
        }
        if goose_ir::GlobalContext::current().monotonic_ns() < state.open_until_ns {
            return None;
        }
        if self
            .probing
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            state.next_probe_epoch = state.next_probe_epoch.wrapping_add(1);
            let epoch = state.next_probe_epoch;
            state.active_probe_epoch = Some(epoch);
            Some(CircuitBreakerPermit {
                breaker: Some(self),
                epoch,
            })
        } else {
            None
        }
    }

    pub(crate) fn record_failure(&self, op: &str, detail: &str) {
        self.disk_errors.fetch_add(1, Ordering::Relaxed);
        let now_ns = goose_ir::GlobalContext::current().monotonic_ns();
        let cooldown_ns = u64::try_from(self.cooldown.as_nanos()).unwrap_or(u64::MAX);
        let mut state = self.state.lock();
        let was_half_open_probe = state.active_probe_epoch.take().is_some();
        if was_half_open_probe {
            self.probing.store(false, Ordering::Release);
        }
        state.consecutive_failures = state.consecutive_failures.saturating_add(1);
        if was_half_open_probe || state.consecutive_failures >= self.threshold {
            state.consecutive_failures = 0;
            state.open_until_ns = now_ns.saturating_add(cooldown_ns);
            let trip_count = self.trips.fetch_add(1, Ordering::Relaxed) + 1;
            log::warn!(
                "Object cache circuit breaker opened (trip #{trip_count}, cooldown={:?}, half_open_probe={was_half_open_probe}) after disk error ({op}): {detail}",
                self.cooldown,
            );
        }
    }

    pub(crate) fn record_success(&self) {
        let mut state = self.state.lock();
        let was_probing = state.active_probe_epoch.take().is_some();
        if was_probing {
            self.probing.store(false, Ordering::Release);
        }
        if was_probing || state.consecutive_failures != 0 || state.open_until_ns != 0 {
            state.consecutive_failures = 0;
            state.open_until_ns = 0;
        }
    }

    pub(crate) fn disk_errors(&self) -> u64 {
        self.disk_errors.load(Ordering::Relaxed)
    }

    pub(crate) fn trips(&self) -> u64 {
        self.trips.load(Ordering::Relaxed)
    }
}

fn probe_device_id(dir: &Path) -> u64 {
    for candidate in dir.ancestors() {
        let target = if candidate.as_os_str().is_empty() {
            Path::new(".")
        } else {
            candidate
        };
        if let Ok(Some(snap)) = OsVolumeProbe.snapshot(target) {
            return snap.device_id;
        }
    }
    0
}

pub struct CachingObjectStore {
    allow_scan_fill: bool,
    inner: Arc<dyn ObjectStore>,
    origins: Arc<origins::CacheOrigins>,
    pub(crate) hot: Arc<LazyTier>,
    pub(crate) scan: Arc<LazyTier>,
    block: usize,
    pub(crate) flights: Arc<Flights>,
    leases: Arc<Mutex<VersionLeases>>,
    pub(crate) refill: Arc<ScanRefill>,
    pub(crate) bypasses: Arc<AtomicU64>,
    pub(crate) circuit_breaker: Arc<CacheCircuitBreaker>,
    pub(crate) fills_suspended: Arc<AtomicBool>,
    cache_device_id: Arc<AtomicU64>,
}
impl Drop for CachingObjectStore {
    fn drop(&mut self) {
        self.origins.detach(&self.inner);
    }
}

async fn open_cache(path: PathBuf, config: CacheConfig) -> exn::Result<Cache, IoError> {
    let handle = io_runtime().handle().clone();
    let result = match Cache::open_with_handle(&path, config.clone(), handle.clone()).await {
        Err(error) if error.kind() == CacheErrorKind::CorruptData => {
            log::warn!("Discarding corrupt cache at '{}'", path.display());
            for suffix in ["", ".state", ".image", ".image.next"] {
                let mut name = path.as_os_str().to_owned();
                name.push(suffix);
                match std::fs::remove_file(&name) {
                    Ok(()) => {}
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => {
                        return Err(crate::local_access_error(Path::new(&name), error).into());
                    }
                }
            }
            Cache::open_with_handle(&path, config, handle).await
        }
        result => result,
    };
    result.map_err(|error| exn::Exn::new(IoError::transport(error.to_string())))
}

impl CachingObjectStore {
    pub async fn open(
        dir: &Path,
        settings: &CacheSettings,
        inner: Arc<dyn ObjectStore>,
    ) -> exn::Result<Self, IoError> {
        let parallelism = goose_ir::GlobalContext::current().available_parallelism();
        Self::open_configured(
            dir,
            settings,
            settings.configs_at(Some(dir), parallelism)?,
            inner,
        )
    }

    /// Opens the tiers with configurations already derived from `settings`, so tests can
    /// pick the host parallelism that shapes them.
    pub(crate) fn open_configured(
        dir: &Path,
        settings: &CacheSettings,
        (meta_config, data_config): (CacheConfig, CacheConfig),
        inner: Arc<dyn ObjectStore>,
    ) -> exn::Result<Self, IoError> {
        let refill_bytes = (data_config.runtime().managed_memory_limit_bytes / 4)
            .min(16 << 20)
            .max(settings.cache_block_bytes);
        let origins = Arc::new(origins::CacheOrigins::default());
        origins.attach(&inner);
        let device_id = probe_device_id(dir);
        Ok(Self {
            origins,
            allow_scan_fill: true,
            inner,
            hot: Arc::new(LazyTier::new(dir.join("metadata.cache"), meta_config)),
            scan: Arc::new(LazyTier::new(dir.join("blocks.cache"), data_config)),
            block: settings.cache_block_bytes,
            flights: Arc::new(Mutex::default()),
            leases: Arc::new(Mutex::default()),
            refill: Arc::new(ScanRefill::new(refill_bytes)),
            bypasses: Arc::new(0.into()),
            circuit_breaker: Arc::new(CacheCircuitBreaker::new(
                DEFAULT_CIRCUIT_BREAKER_THRESHOLD,
                DEFAULT_CIRCUIT_BREAKER_COOLDOWN,
            )),
            fills_suspended: Arc::new(AtomicBool::new(false)),
            cache_device_id: Arc::new(AtomicU64::new(device_id)),
        })
    }

    /// Configures custom disk-error circuit breaker policy for deterministic testing.
    pub fn with_circuit_breaker(mut self, threshold: u32, cooldown: Duration) -> Self {
        self.circuit_breaker = Arc::new(CacheCircuitBreaker::new(threshold, cooldown));
        self
    }

    /// Overrides the cache device identifier used by [`crate::SpillSpaceReclaimer`] matching.
    pub fn with_device_id(self, device_id: u64) -> Self {
        self.cache_device_id.store(device_id, Ordering::Release);
        self
    }

    pub fn is_circuit_breaker_open(&self) -> bool {
        self.circuit_breaker.is_open()
    }

    pub fn fills_suspended(&self) -> bool {
        self.fills_suspended.load(Ordering::Acquire)
    }

    fn matches_device(&self, device_id: u64) -> bool {
        let local = self.cache_device_id.load(Ordering::Acquire);
        device_id == 0 || local == 0 || local == device_id
    }

    /// Returns a view sharing the cache tiers and version leases over another backing store.
    pub fn with_inner(&self, inner: Arc<dyn ObjectStore>) -> Arc<Self> {
        self.view(inner, self.allow_scan_fill)
    }

    fn view(&self, inner: Arc<dyn ObjectStore>, allow_scan_fill: bool) -> Arc<Self> {
        self.origins.attach(&inner);
        Arc::new(Self {
            origins: self.origins.clone(),
            allow_scan_fill,
            inner,
            hot: Arc::clone(&self.hot),
            scan: Arc::clone(&self.scan),
            block: self.block,
            flights: Arc::clone(&self.flights),
            leases: Arc::clone(&self.leases),
            refill: Arc::clone(&self.refill),
            bypasses: Arc::clone(&self.bypasses),
            circuit_breaker: Arc::clone(&self.circuit_breaker),
            fills_suspended: Arc::clone(&self.fills_suspended),
            cache_device_id: Arc::clone(&self.cache_device_id),
        })
    }

    pub async fn close_warm(&self) -> exn::Result<(), IoError> {
        self.refill.close().await;
        let (hot, scan) = tokio::join!(self.hot.close_warm(), self.scan.close_warm());
        hot.and(scan)
    }

    pub fn stats(&self) -> Option<CacheStats> {
        let (inner_get_requests, inner_bytes_transferred) = self.origins.totals();
        let mut stats = CacheStats {
            bypasses: self.bypasses.load(Ordering::Relaxed),
            metadata_read_admission_fallbacks: self
                .hot
                .read_admission_fallbacks
                .load(Ordering::Relaxed),
            scan_read_admission_fallbacks: self
                .scan
                .read_admission_fallbacks
                .load(Ordering::Relaxed),
            startup_mode: "Unopened".into(),
            inner_get_requests,
            inner_bytes_transferred,
            disk_errors: self.circuit_breaker.disk_errors(),
            circuit_breaker_trips: self.circuit_breaker.trips(),
            circuit_breaker_open: self.circuit_breaker.is_open(),
            fills_suspended: self.fills_suspended.load(Ordering::Acquire),
            ..Default::default()
        };
        let mut mode = None;
        for tier in [&self.hot, &self.scan] {
            stats.managed_memory_limit_bytes += tier.config.runtime().managed_memory_limit_bytes;
            if let Some((cache, _)) = tier.opened.get() {
                let snapshot = cache.snapshot().ok()?;
                stats.l1_hits += snapshot.l1_hits;
                stats.l2_hits += snapshot.l2_hits;
                stats.l2_misses += snapshot.l2_misses;
                stats.l2_read_overloads += snapshot.l2_read_overloads;
                stats.l2_read_busy_misses += snapshot.l2_read_busy_misses;
                stats.l2_read_memory_misses += snapshot.l2_read_memory_misses;
                stats.write_rejections += snapshot.write_rejections;
                stats.managed_memory_bytes += snapshot.managed_memory_bytes;
                stats.peak_disk_bytes += snapshot.logical_disk_peak_bytes;
                let startup = cache.startup_mode();
                stats.startup_mode = if mode.is_some_and(|previous| previous != startup) {
                    "Mixed".into()
                } else {
                    format!("{startup:?}")
                };
                mode = Some(startup);
            }
        }
        Some(stats)
    }

    fn lease_identity(key: &str, namespace: Option<&str>) -> [u8; 32] {
        let mut hash = blake3::Hasher::new();
        if let Some(namespace) = namespace {
            hash.update(&[1]);
            hash.update(&(namespace.len() as u64).to_le_bytes());
            hash.update(namespace.as_bytes());
        } else {
            hash.update(&[0]);
        }
        hash.update(key.as_bytes());
        *hash.finalize().as_bytes()
    }

    pub(crate) fn lease_key(key: &str, namespace: Option<&str>) -> LeaseKey {
        LeaseKey {
            location: invalidation_location(key),
            identity: Self::lease_identity(key, namespace),
        }
    }

    async fn read_origin<T>(
        &self,
        bytes: u64,
        read: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        let io = crate::IoGlobalContext::current();
        crate::object_store::before_deadline(
            crate::object_store::io_deadline(),
            io.read(self.inner.as_ref(), bytes, read),
        )
        .await
    }

    async fn read_after_lookup<T>(
        &self,
        tier: &LazyTier,
        admission_rejected: bool,
        bytes: u64,
        read: impl Future<Output = exn::Result<T, IoError>>,
    ) -> exn::Result<T, IoError> {
        self.read_origin(bytes, async {
            if admission_rejected {
                tier.read_admission_fallbacks
                    .fetch_add(1, Ordering::Relaxed);
            }
            read.await
        })
        .await
    }

    fn inspect_lease(
        &self,
        key: &str,
        namespace: Option<&str>,
    ) -> (
        Option<ObjectReadMetadata>,
        Option<ObjectReadMetadata>,
        Option<LeaseProbe>,
    ) {
        if key.len() > MAX_LEASE_PATH_BYTES {
            return (None, None, None);
        }
        let ttl = self.version_lease_ttl(key).unwrap_or(Duration::ZERO);
        let key = Self::lease_key(key, namespace);
        let leases = self.leases.lock();
        let (mut hit, mut guess) = (None, None);
        if let Some(lease) = leases
            .entries
            .get(&key)
            // An unversioned observation only fences older probes. Never use it
            // to satisfy a metadata lookup or to read cached bytes.
            .filter(|lease| lease.metadata.version.is_some())
        {
            if lease.published.elapsed() < lease.ttl.min(ttl) {
                hit = Some(lease.metadata);
            } else {
                guess = Some(lease.metadata);
            }
        }
        (
            hit,
            guess,
            Some(LeaseProbe {
                key,
                ttl,
                sampled: Instant::now(),
                generation: leases.generation,
            }),
        )
    }

    async fn metadata_after_authorization(
        &self,
        key: &str,
        namespace: Option<&str>,
        reuse_lease: bool,
        origin: impl Future<Output = exn::Result<Option<ObjectReadMetadata>, IoError>>,
    ) -> exn::Result<(Option<ObjectReadMetadata>, bool), IoError> {
        let (hit, _, probe) = self.inspect_lease(key, namespace);
        if let Some(metadata) = hit.filter(|_| reuse_lease) {
            return Ok((Some(metadata), true));
        }
        let metadata = self.read_origin(0, origin).await?;
        if let (Some(probe), Some(metadata)) = (probe, metadata) {
            self.publish_lease(probe, metadata);
        }
        Ok((metadata, false))
    }

    fn lease_probe(
        &self,
        key: &str,
        namespace: Option<&str>,
    ) -> (Option<ObjectReadMetadata>, Option<LeaseProbe>) {
        let (hit, _, probe) = self.inspect_lease(key, namespace);
        (hit, probe.filter(|probe| !probe.ttl.is_zero()))
    }

    fn publish_lease(&self, probe: LeaseProbe, metadata: ObjectReadMetadata) {
        let LeaseProbe {
            key: lease_key,
            ttl,
            sampled,
            generation,
        } = probe;
        let mut leases = self.leases.lock();
        // A mutation or newer probe must not be overwritten by an older answer.
        if leases.generation == generation
            && (ttl.is_zero() || sampled.elapsed() < ttl)
            && leases
                .entries
                .get(&lease_key)
                .is_none_or(|lease| lease.published < sampled)
        {
            if leases.entries.len() >= MAX_VERSION_LEASES {
                leases
                    .entries
                    .retain(|_, lease| lease.published.elapsed() < lease.ttl);
                if leases.entries.len() >= MAX_VERSION_LEASES {
                    evict_oldest_half(&mut leases.entries);
                }
            }
            leases.entries.insert(
                lease_key,
                VersionLease {
                    published: sampled,
                    ttl,
                    metadata,
                },
            );
        }
    }

    async fn version_after_authorization(
        &self,
        key: &str,
        namespace: Option<&str>,
        reuse_lease: bool,
    ) -> exn::Result<(Option<ObjectReadMetadata>, bool), IoError> {
        let origin = async {
            self.inner.version(key).await.map(|version| {
                version.map(|(length, version)| ObjectReadMetadata {
                    length,
                    version: Some(version),
                })
            })
        };
        self.metadata_after_authorization(key, namespace, reuse_lease, origin)
            .await
    }

    /// Probes the origin after a cached read's block reads and reports whether the object
    /// still has the version the blocks were keyed by. Because a version names one content,
    /// observing it before and after a range read proves the bytes belong to it.
    async fn confirm_version(
        &self,
        key: &str,
        namespace: Option<&str>,
        length: u64,
        version: u64,
    ) -> exn::Result<bool, IoError> {
        let (current, _) = self
            .version_after_authorization(key, namespace, false)
            .await?;
        Ok(current
            == Some(ObjectReadMetadata {
                length,
                version: Some(version),
            }))
    }

    pub fn invalidate_version(&self, key: &str) {
        let location = invalidation_location(key);
        let mut leases = self.leases.lock();
        leases.generation = leases.generation.wrapping_add(1);
        leases
            .entries
            .retain(|candidate, _| candidate.location != location);
    }

    pub fn invalidate_version_prefix(&self, key: &str) {
        let location = invalidation_location(key);
        let prefix = location.trim_end_matches('/');
        let mut leases = self.leases.lock();
        leases.generation = leases.generation.wrapping_add(1);
        leases.entries.retain(|candidate, _| {
            !crate::credentials::path_within_prefix(&candidate.location, prefix)
        });
    }

    fn record_cache_error(&self, op: &str, err: &CacheError) {
        Self::count_cache_error(&self.bypasses, &self.circuit_breaker, op, err);
    }

    pub(crate) fn count_cache_error(
        bypasses: &AtomicU64,
        circuit_breaker: &CacheCircuitBreaker,
        op: &str,
        err: &CacheError,
    ) {
        bypasses.fetch_add(1, Ordering::Relaxed);
        if !is_transient_cache_error(err.kind()) {
            log::warn!(
                "cache2 {op} failed with non-transient error ({:?}): {err}",
                err.kind()
            );
            circuit_breaker.record_failure(op, &err.to_string());
        }
    }

    pub(crate) fn record_open_failure(&self, tier: &LazyTier, error: &IoError) {
        self.bypasses.fetch_add(1, Ordering::Relaxed);
        if matches!(
            error.code,
            ErrorCode::MemoryLimitExceeded | ErrorCode::Cancelled | ErrorCode::Timeout
        ) || error.message.contains("Object cache tier is closed")
        {
            return;
        }
        log::warn!(
            "Optional object cache open failed at '{}' (bypassing to origin): {}",
            tier.path.display(),
            error.message
        );
        self.circuit_breaker.record_failure("open", &error.message);
    }
    pub(crate) fn block_keys(
        &self,
        obj_key: &str,
        namespace: Option<&str>,
        version: u64,
        hint: CacheHint,
    ) -> impl Fn(u32) -> Vec<u8> {
        let mut prefix = blake3::Hasher::new();
        if let Some(namespace) = namespace {
            prefix.update(b"ns:");
            prefix.update(namespace.as_bytes());
            prefix.update(&[0]);
        }
        prefix.update(obj_key.as_bytes());
        prefix.update(&(self.block as u64).to_le_bytes());
        let scan_hash = (hint == CacheHint::ScanColumn).then(|| prefix.finalize());
        move |index| {
            let mut key = Vec::with_capacity(29);
            let digest = if let Some(digest) = scan_hash {
                key.push(b'D');
                digest
            } else {
                key.push(b'F');
                prefix.clone().update(&index.to_le_bytes()).finalize()
            };
            key.extend_from_slice(&digest.as_bytes()[..16]);
            key.extend_from_slice(&version.to_le_bytes());
            if hint == CacheHint::ScanColumn {
                key.extend_from_slice(&index.to_le_bytes());
            }
            key
        }
    }

    pub(crate) async fn read(
        &self,
        obj_key: &str,
        ranges: &[ByteRange],
        opts: CoalesceOptions,
        hint: CacheHint,
        pinned: Option<ObjectReadMetadata>,
    ) -> exn::Result<Vec<Bytes>, IoError> {
        crate::object_store::before_deadline(
            crate::object_store::io_deadline(),
            self.read_cached(obj_key, ranges, opts, hint, pinned, RefillMode::Optional),
        )
        .await
    }

    pub(crate) async fn read_cached(
        &self,
        obj_key: &str,
        ranges: &[ByteRange],
        mut opts: CoalesceOptions,
        hint: CacheHint,
        pinned: Option<ObjectReadMetadata>,
        refill: RefillMode,
    ) -> exn::Result<Vec<Bytes>, IoError> {
        let refill = if (!self.allow_scan_fill && hint == CacheHint::ScanColumn)
            || self.fills_suspended.load(Ordering::Acquire)
        {
            RefillMode::Bypass
        } else {
            refill
        };
        let namespace = self.inner.authorized_cache_namespace_async(obj_key).await?;
        let namespace = namespace.as_deref();
        let read_at = |opts, snapshot| {
            let bytes = ranges
                .iter()
                .fold(0u64, |n, r| n.saturating_add(r.len as u64));
            let read = match snapshot {
                Some(expected) => self
                    .inner
                    .get_ranges_pinned_with_hint(obj_key, ranges, opts, hint, expected),
                None => self
                    .inner
                    .get_ranges_coalesced_with_hint(obj_key, ranges, opts, hint),
            };
            self.read_origin(bytes, read)
        };
        let read_origin = |opts| read_at(opts, pinned);
        if let Some(expected) = pinned {
            verify_pinned_ranges(ranges, expected)?;
            if expected.version.is_none() {
                return read_origin(opts).await;
            }
        }
        let outside_file = || {
            IoError::data_corruption(format!(
                "Object range outside file {}",
                crate::redact_uri(obj_key)
            ))
        };
        let required_end = ranges
            .iter()
            .try_fold(0_u64, |end, range| {
                range.end().map(|range_end| end.max(range_end))
            })
            .ok_or_else(outside_file)?;
        let probe = async {
            let (version, leased) = self
                .version_after_authorization(obj_key, namespace, true)
                .await?;
            if leased
                && (pinned.is_some_and(|expected| version != Some(expected))
                    || version.is_some_and(|metadata| required_end > metadata.length))
            {
                self.invalidate_version(obj_key);
                return self
                    .version_after_authorization(obj_key, namespace, false)
                    .await
                    .map(|(version, _)| version);
            }
            Ok(version)
        };
        // An unpinned read of an object observed before looks its blocks up under that
        // version and confirms it with one origin request after its reads, so a miss costs
        // one range read and one version probe instead of a probe on each side of the read.
        let guess = pinned
            .is_none()
            .then(|| self.inspect_lease(obj_key, namespace).1)
            .flatten()
            .filter(|metadata| {
                required_end <= metadata.length && ranges.iter().any(|range| range.len > 0)
            });
        let guessed = guess.is_some();
        let observed = match guess {
            Some(metadata) => Ok(Some(metadata)),
            None => probe.await,
        };
        let (length, version) = match observed {
            Ok(actual) if pinned.is_some_and(|expected| actual != Some(expected)) => {
                exn::bail!(IoError::cas_conflict("Object changed during a pinned read"));
            }
            Ok(Some(ObjectReadMetadata {
                length,
                version: Some(version),
            })) => (length, version),
            Ok(_) => return read_origin(opts).await,
            Err(error) if error.code == ErrorCode::Transport => {
                self.bypasses.fetch_add(1, Ordering::Relaxed);
                return read_origin(opts).await;
            }
            Err(error) if pinned.is_some() && error.code == ErrorCode::TableNotFound => {
                exn::bail!(IoError::cas_conflict(
                    "Object disappeared during a pinned read"
                ));
            }
            Err(error) => return Err(error),
        };
        let block_keys = self.block_keys(obj_key, namespace, version, hint);
        let mut blocks = BTreeMap::new();
        // cache2 caps a charged L1 entry at 256 KiB, including its key.
        let size = match hint {
            CacheHint::HotMetadata => self.block.min(128 << 10),
            CacheHint::ScanColumn => self.block,
        } as u64;
        for r in ranges {
            let end = r.end().filter(|n| *n <= length).ok_or_else(outside_file)?;
            if r.len == 0 {
                continue;
            }
            for n in r.start / size..=(end - 1) / size {
                let Ok(index) = u32::try_from(n) else {
                    return read_origin(opts).await;
                };
                // Several columns can overlap the same block. Retain their
                // enclosing span so a bypass miss need not read its unused edges.
                let start = n * size;
                let lo = r.start.max(start);
                let hi = end.min(start.saturating_add(size));
                let (_, span) = blocks
                    .entry(index)
                    .or_insert_with(|| (block_keys(index), lo..hi));
                span.start = span.start.min(lo);
                span.end = span.end.max(hi);
            }
        }
        if blocks.is_empty() {
            return Ok(vec![Bytes::new(); ranges.len()]);
        }
        let Some(_cb_permit) = self.circuit_breaker.try_enter() else {
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            return read_origin(opts).await;
        };
        let tier = if hint == CacheHint::HotMetadata {
            &self.hot
        } else {
            &self.scan
        };
        let cache = match tier.open().await {
            Ok(cache) => {
                if self.cache_device_id.load(Ordering::Relaxed) == 0 {
                    let dev = probe_device_id(&tier.path);
                    if dev != 0 {
                        self.cache_device_id.store(dev, Ordering::Release);
                    }
                }
                cache
            }
            Err(error) => {
                self.record_open_failure(tier, &error);
                return read_origin(opts).await;
            }
        };
        let mut leaders = Vec::new();
        let mut waiting = BTreeMap::new();
        {
            let mut flights = self.flights.lock();
            for (index, (key, span)) in blocks {
                let f = flights.entry(key.clone()).or_insert_with(|| {
                    let flight = Arc::new(Flight {
                        ready: Default::default(),
                        result: OnceLock::new(),
                    });
                    leaders.push((
                        index,
                        Leader {
                            key,
                            flight: flight.clone(),
                            table: self.flights.clone(),
                        },
                    ));
                    flight
                });
                waiting.insert(index, (f.clone(), span));
            }
        }
        // Enroll all keys before yielding. Complete owned fills before awaiting
        // followers, even when two overlapping requests own different blocks.
        let mut missing = Vec::new();
        let mut admission_rejected = false;
        let mut leaders = leaders.into_iter();
        while leaders.len() > 0 {
            let lookups = leaders
                .by_ref()
                .take(64)
                .map(
                    |(index, leader)| -> BoxFuture<'_, exn::Result<_, IoError>> {
                        Box::pin(async move {
                            let _permit = tier
                                .device
                                .get()
                                .expect("open cache device")
                                .acquire_async(size)
                                .await?;
                            let start = u64::from(index) * size;
                            let expected_len = (length - start).min(size) as usize;
                            let hit = cache.get(&leader.key).await.map(|value| {
                                value.and_then(|v| {
                                    if v.as_ref().len() == expected_len {
                                        // Return cache2's managed read buffer with this
                                        // lookup, before waiting for its 63 siblings.
                                        Some(Bytes::copy_from_slice(v.as_ref()))
                                    } else {
                                        self.bypasses.fetch_add(1, Ordering::Relaxed);
                                        log::warn!(
                                            "Cache block length did not match the object version"
                                        );
                                        None
                                    }
                                })
                            });
                            Ok((index, leader, hit))
                        })
                    },
                )
                .collect();
            for (index, leader, hit) in JoinAllResults::new(lookups).await? {
                let start = u64::from(index) * size;
                let expected_len = (length - start).min(size) as usize;
                match hit {
                    Ok(Some(value)) => {
                        self.circuit_breaker.record_success();
                        leader.finish(Ok(value));
                        continue;
                    }
                    Ok(None) => {
                        self.circuit_breaker.record_success();
                    }
                    Err(err) => {
                        admission_rejected |= err.kind() == CacheErrorKind::Overloaded;
                        self.record_cache_error("get", &err);
                    }
                }
                let range = if matches!(refill, RefillMode::Bypass) {
                    let (_, span) = &waiting[&index];
                    ByteRange::new(span.start, (span.end - span.start) as usize)
                } else {
                    ByteRange::new(start, expected_len)
                };
                missing.push((leader, range));
            }
        }
        if !missing.is_empty() {
            opts.max_gap_bytes = opts.max_gap_bytes.min(size as usize - 1);
            let holes = missing.iter().map(|(_, r)| *r).collect::<Vec<_>>();
            let fill = async {
                let bytes = holes
                    .iter()
                    .fold(0u64, |n, r| n.saturating_add(r.len as u64));
                let read = match pinned {
                    Some(expected) => self
                        .inner
                        .get_ranges_pinned_with_hint(obj_key, &holes, opts, hint, expected),
                    None => self
                        .inner
                        .get_ranges_coalesced_with_hint(obj_key, &holes, opts, hint),
                };
                let data = self
                    .read_after_lookup(tier, admission_rejected, bytes, read)
                    .await?;
                // A pinned origin read checks its own version. Otherwise a probe after the
                // read must match the version the blocks are keyed by.
                if pinned.is_none()
                    && !self
                        .confirm_version(obj_key, namespace, length, version)
                        .await?
                {
                    if guessed {
                        return Ok(None);
                    }
                    exn::bail!(IoError::cas_conflict("Object changed during cache fill"));
                }
                crate::object_store::validate_range_batch(&holes, &data)?;
                Ok::<_, exn::Exn<IoError>>(Some(data))
            };
            let data = match fill.await {
                Ok(Some(data)) => data,
                Ok(None) => {
                    // The object changed since it was last observed. Readers waiting on these
                    // blocks read the origin directly, as this one does; the confirming probe
                    // recorded the current version for the next read.
                    for (leader, _) in missing {
                        leader.finish(Err(IoError::new(
                            ErrorCode::Cancelled,
                            "Object changed since its cached version was observed",
                        )));
                    }
                    self.bypasses.fetch_add(1, Ordering::Relaxed);
                    return read_origin(opts).await;
                }
                Err(error) => {
                    self.invalidate_version(obj_key);
                    for (leader, _) in missing {
                        leader.finish(Err((*error).clone()));
                    }
                    if error.code == ErrorCode::Transport {
                        self.bypasses.fetch_add(1, Ordering::Relaxed);
                        return read_origin(opts).await;
                    }
                    return Err(error);
                }
            };
            let fills = missing.into_iter().map(|(leader, _)| leader).zip(data);
            if matches!(refill, RefillMode::Bypass) {
                self.bypasses.fetch_add(1, Ordering::Relaxed);
                for ((leader, bytes), hole) in fills.zip(&holes) {
                    leader.finish_at((hole.start % size) as usize, Ok(bytes));
                }
            } else if hint == CacheHint::ScanColumn {
                self.publish_scan(fills, refill).await;
            } else {
                let bytes = holes.iter().map(|range| range.len as u64).sum();
                let _disk = tier
                    .device
                    .get()
                    .expect("open cache device")
                    .acquire_async(bytes)
                    .await?;
                for (leader, bytes) in fills {
                    if self.fills_suspended.load(Ordering::Acquire)
                        || self.circuit_breaker.is_open()
                    {
                        self.bypasses.fetch_add(1, Ordering::Relaxed);
                    } else {
                        match cache.put(&leader.key, &bytes) {
                            Ok(_) => self.circuit_breaker.record_success(),
                            Err(err) => self.record_cache_error("put", &err),
                        }
                    }
                    leader.finish(Ok(bytes));
                }
            }
        } else if guessed {
            // Every block this read leads was cached under the observed version. Blocks under
            // a version always hold its bytes, so one probe proves they are still current.
            match self
                .confirm_version(obj_key, namespace, length, version)
                .await
            {
                Ok(true) => {}
                Ok(false) => {
                    self.bypasses.fetch_add(1, Ordering::Relaxed);
                    return read_origin(opts).await;
                }
                Err(error) if error.code == ErrorCode::Transport => {
                    self.bypasses.fetch_add(1, Ordering::Relaxed);
                    return read_origin(opts).await;
                }
                Err(error) => return Err(error),
            }
        }
        let mut data = BTreeMap::new();
        for (index, (flight, span)) in waiting {
            flight.ready.wait().await;
            match flight.result.get().expect("finished flight").clone() {
                Ok((offset, bytes)) => {
                    // A concurrent leader may have requested a different span.
                    // Never return partial data or mix it with another version.
                    let start = u64::from(index) * size + offset as u64;
                    if start > span.start || start + (bytes.len() as u64) < span.end {
                        self.bypasses.fetch_add(1, Ordering::Relaxed);
                        // This fallback can issue multiple GETs even for an unpinned
                        // caller. Bind the entire batch to the observed version.
                        let snapshot = ObjectReadMetadata {
                            length,
                            version: Some(version),
                        };
                        return read_at(opts, Some(snapshot)).await;
                    }
                    data.insert(index, (offset, bytes));
                }
                Err(error) if error.code == ErrorCode::Transport => {
                    self.bypasses.fetch_add(1, Ordering::Relaxed);
                    return read_origin(opts).await;
                }
                Err(error)
                    if error.code == ErrorCode::Cancelled
                        && crate::object_store::io_deadline().remaining_ms() != Some(0) =>
                {
                    return read_origin(opts).await;
                }
                Err(error) => return Err(error.into()),
            }
        }
        let mut outputs = Vec::with_capacity(ranges.len());
        for r in ranges {
            let mut pos = r.start;
            let end = r.end().unwrap();
            let mut buffer = Vec::new();
            while pos < end {
                let (base, block) = &data[&((pos / size) as u32)];
                let offset = (pos % size) as usize - *base;
                let n = block.len().saturating_sub(offset).min((end - pos) as usize);
                if n == 0 {
                    exn::bail!(IoError::data_corruption(
                        "Cache block does not cover the requested range"
                    ));
                }
                if n == r.len {
                    outputs.push(block.slice(offset..offset + n));
                    break;
                }
                if buffer.is_empty() {
                    buffer.reserve(r.len)
                }
                buffer.extend_from_slice(&block[offset..offset + n]);
                pos += n as u64;
            }
            if r.len == 0 || !buffer.is_empty() {
                outputs.push(Bytes::from(buffer))
            }
        }
        Ok(outputs)
    }
}
impl ObjectStore for CachingObjectStore {
    fn schedules_reads(&self) -> bool {
        true
    }

    fn supports_local_replay(&self) -> bool {
        self.inner.supports_local_replay()
    }

    fn authorize_read(&self, key: &str) -> exn::Result<(), IoError> {
        self.inner.authorize_read(key)
    }

    fn authorize_read_async<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<(), IoError>> {
        self.inner.authorize_read_async(key)
    }

    fn authorized_cache_namespace(&self, key: &str) -> exn::Result<Option<String>, IoError> {
        self.inner.authorized_cache_namespace(key)
    }

    fn authorized_cache_namespace_async<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<String>, IoError>> {
        self.inner.authorized_cache_namespace_async(key)
    }

    fn version_lease_ttl(&self, key: &str) -> Option<Duration> {
        let path = key
            .split(['?', '#'])
            .next()
            .unwrap_or(key)
            .trim_end_matches('/');
        if crate::goose_db::is_goose_location(path) {
            return None;
        }
        self.inner.version_lease_ttl(key)
    }

    fn version<'a>(
        &'a self,
        k: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            let namespace = self.inner.authorized_cache_namespace_async(k).await?;
            self.version_after_authorization(k, namespace.as_deref(), true)
                .await
                .map(|(metadata, _)| {
                    metadata.and_then(|meta| meta.version.map(|version| (meta.length, version)))
                })
        })
    }

    fn try_read_suffix_with_metadata<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError>> {
        Box::pin(crate::object_store::before_deadline(
            crate::object_store::io_deadline(),
            self.read_suffix(key, max_bytes),
        ))
    }

    fn file_len<'a>(&'a self, k: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move { self.file_metadata(k).await.map(|metadata| metadata.length) })
    }

    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(async move {
            let namespace = self.inner.authorized_cache_namespace_async(key).await?;
            let origin = async { self.inner.file_metadata(key).await.map(Some) };
            let (metadata, _) = self
                .metadata_after_authorization(key, namespace.as_deref(), true, origin)
                .await?;
            Ok(metadata.expect("file metadata always has a length"))
        })
    }

    fn get_range<'a>(
        &'a self,
        k: &'a str,
        s: u64,
        n: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.get_with_hint(k, s, n, CacheHint::ScanColumn)
    }
    fn get_with_hint<'a>(
        &'a self,
        k: &'a str,
        s: u64,
        n: usize,
        h: CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            self.read(k, &[ByteRange::new(s, n)], Default::default(), h, None)
                .await?
                .into_iter()
                .next()
                .ok_or_else(|| exn::Exn::new(IoError::transport("Object store returned no range")))
        })
    }
    fn get_prefetch_ranges<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        planned_bytes: u64,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        let fits = planned_bytes <= self.scan.config.storage().capacity_bytes();
        let local_replay = self.inner.supports_local_replay();
        if !self.allow_scan_fill || ranges.is_empty() || (fits && local_replay) {
            return self.get_ranges_coalesced(key, ranges, opts);
        }
        if !local_replay {
            let mode = if fits {
                RefillMode::WorkingSet
            } else {
                RefillMode::Bypass
            };
            return Box::pin(crate::object_store::before_deadline(
                crate::object_store::io_deadline(),
                self.read_cached(key, ranges, opts, CacheHint::ScanColumn, None, mode),
            ));
        }
        // A local bulk scan larger than the data tier cycles it on every pass.
        // Use the OS page cache and keep the same authorized, version-pinned reads.
        Box::pin(async move {
            let expected = self.file_metadata(key).await?;
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            let requested = ranges
                .iter()
                .fold(0u64, |n, r| n.saturating_add(r.len as u64));
            self.read_origin(
                requested,
                self.inner.get_ranges_pinned_with_hint(
                    key,
                    ranges,
                    opts,
                    CacheHint::ScanColumn,
                    expected,
                ),
            )
            .await
        })
    }

    fn get_ranges_coalesced<'a>(
        &'a self,
        k: &'a str,
        r: &'a [ByteRange],
        opts: CoalesceOptions,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.get_ranges_coalesced_with_hint(k, r, opts, CacheHint::ScanColumn)
    }
    fn get_ranges_coalesced_with_hint<'a>(
        &'a self,
        k: &'a str,
        r: &'a [ByteRange],
        opts: CoalesceOptions,
        hint: CacheHint,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(self.read(k, r, opts, hint, None))
    }

    fn get_ranges_pinned_with_hint<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
        hint: CacheHint,
        expected: ObjectReadMetadata,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        Box::pin(self.read(key, ranges, opts, hint, Some(expected)))
    }
    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        self.inner.metrics()
    }
    fn cache_namespace(&self, key: &str) -> Option<String> {
        self.inner.cache_namespace(key)
    }
    fn cache_stats(&self) -> Option<CacheStats> {
        self.stats()
    }
}
pub fn worker_cache_scope(id: &str) -> String {
    let digest = blake3::hash(id.as_bytes()).to_hex();
    format!("workers/{}", &digest[..32])
}
pub fn process_stats() -> Option<CacheStats> {
    let cache = process_cache()?;
    ObjectStoreMetrics::snapshot_for(cache.as_ref()).1
}
pub fn process_cache() -> Option<Arc<CachingObjectStore>> {
    let cache = crate::IoGlobalContext::current()
        .object_cache
        .read()
        .clone()?;
    Some(if REPLAY_SOURCE.try_with(|_| ()).is_ok() {
        cache.view(cache.inner.clone(), false)
    } else {
        cache
    })
}
pub(crate) fn invalidate_process_cache_version(key: &str) {
    if let Some(cache) = process_cache() {
        cache.invalidate_version(key);
    }
}

pub(crate) fn invalidate_process_cache_version_prefix(key: &str) {
    if let Some(cache) = process_cache() {
        cache.invalidate_version_prefix(key);
    }
}

/// Wraps `inner` with the process-wide `cache2` [`CachingObjectStore`] when installed,
/// sharing its L1/L2 tiers across local and remote storage backends.
pub fn wrap_with_process_cache(inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
    match process_cache() {
        Some(cache) => cache.with_inner(inner),
        None => inner,
    }
}
impl crate::spill::governor::SpillSpaceReclaimer for CachingObjectStore {
    fn suspend_fills(&self, device_id: u64) {
        if !self.matches_device(device_id) {
            return;
        }
        if !self.fills_suspended.swap(true, Ordering::AcqRel) {
            log::warn!("Spill pressure on device {device_id}: suspending object cache fills");
        }
    }

    fn reclaim(
        &self,
        device_id: u64,
        _target_bytes: u64,
    ) -> exn::Result<crate::spill::governor::ReclaimOutcome, IoError> {
        if !self.matches_device(device_id) {
            return Ok(crate::spill::governor::ReclaimOutcome::default());
        }
        self.suspend_fills(device_id);
        let pinned = self.stats().map_or(0, |s| s.peak_disk_bytes);
        Ok(crate::spill::governor::ReclaimOutcome {
            reclaimed_bytes: 0,
            still_pinned_bytes: pinned,
        })
    }

    fn resume_fills(&self, device_id: u64) {
        if !self.matches_device(device_id) {
            return;
        }
        if self.fills_suspended.swap(false, Ordering::AcqRel) {
            log::info!(
                "Spill pressure subsided on device {device_id}: resuming object cache fills"
            );
        }
    }
}

struct WeakCacheReclaimer(std::sync::Weak<CachingObjectStore>);

impl crate::spill::governor::SpillSpaceReclaimer for WeakCacheReclaimer {
    fn suspend_fills(&self, device_id: u64) {
        if let Some(cache) = self.0.upgrade() {
            cache.suspend_fills(device_id);
        }
    }

    fn reclaim(
        &self,
        device_id: u64,
        target_bytes: u64,
    ) -> exn::Result<crate::spill::governor::ReclaimOutcome, IoError> {
        match self.0.upgrade() {
            Some(cache) => cache.reclaim(device_id, target_bytes),
            None => Ok(crate::spill::governor::ReclaimOutcome::default()),
        }
    }

    fn resume_fills(&self, device_id: u64) {
        if let Some(cache) = self.0.upgrade() {
            cache.resume_fills(device_id);
        }
    }

    fn is_alive(&self) -> bool {
        self.0.strong_count() > 0
    }
}

pub fn install_process_cache(cache: Arc<CachingObjectStore>) -> exn::Result<(), IoError> {
    let context = crate::IoGlobalContext::current();
    let mut slot = context.object_cache.write();
    if slot.is_some() {
        return Err(exn::Exn::new(IoError::transport(
            "Process cache already open",
        )));
    }
    context.parquet_snapshots.invalidate(None);
    context
        .spill_governor()
        .register_reclaimer(Arc::new(WeakCacheReclaimer(Arc::downgrade(&cache))));
    *slot = Some(cache);
    Ok(())
}
pub async fn close_process_cache() -> exn::Result<(), IoError> {
    let cache = crate::IoGlobalContext::current()
        .object_cache
        .write()
        .take();
    if let Some(c) = cache {
        c.close_warm().await?
    }
    Ok(())
}
pub fn hot_reader(path: &Path) -> exn::Result<Box<dyn Read>, IoError> {
    let Some(cache) = process_cache() else {
        return crate::local_io::AdmittedFile::open(path)
            .map(|f| Box::new(f) as Box<dyn Read>)
            .map_err(|e| exn::Exn::new(crate::local_access_error(path, e)));
    };
    let store: Arc<dyn ObjectStore> = cache;
    hot_reader_from_store(&store, &path.to_string_lossy())
}
/// Opens a streaming reader backed by `store` using [`CacheHint::HotMetadata`].
pub fn hot_reader_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<Box<dyn Read>, IoError> {
    let length = crate::object_store::admitted_file_len(store, key)?;
    let reader = crate::CachedObjectReader::new(Arc::clone(store), key.to_owned())
        .with_cache_hint(CacheHint::HotMetadata)
        .with_read_options(crate::ReadOptions {
            stream_buffer_bytes: 128 << 10,
            ..Default::default()
        })
        .without_scan_byte_budget();
    Ok(Box::new(crate::CachedObjectStream::new(reader, length)))
}
/// Reads an entire metadata object via `store` with [`CacheHint::HotMetadata`].
pub fn hot_bytes_from_store(
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<Bytes, IoError> {
    let store = Arc::clone(store);
    let key = key.to_owned();
    let deadline = crate::object_store::io_deadline();
    crate::run_io(crate::object_store::before_deadline(deadline, async move {
        crate::object_store::admitted_hot_bytes_async(store.as_ref(), &key).await
    }))
}
