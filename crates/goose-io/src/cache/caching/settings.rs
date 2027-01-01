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

//! Cache sizing settings, hints, and runtime statistics for [`crate::caching::CachingObjectStore`].

#[cfg(target_os = "linux")]
use std::fs::File;
use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use cache2::CacheConfig;
use cache2::ErrorKind as CacheErrorKind;
use cache2::FillControlOptions;
use cache2::FillLimits;
use cache2::L1EvictionPolicy;
use cache2::ReadAdmission;
use cache2::RuntimeOptions;
use cache2::StorageOptions;
use serde::Deserialize;
use serde::Serialize;

use crate::IoError;
use crate::caching::instance_storage;
use crate::spill::governor::SpillCapacityPolicy;
use crate::spill::volume::OsVolumeProbe;
use crate::spill::volume::SpillVolumeProbe;
use crate::spill::volume::SpillVolumeSnapshot;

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
/// Minimum L2 overhead floor reserved for indexes, region buffers, and worker stacks across
/// both tiers before allocating the remainder of `cache_memory_bytes` to L1 hot blocks.
const MIN_CONTAINER_L2_OVERHEAD_BYTES: usize = 64 << 20;

/// Computes the default per-tier L1 budget for a container cache memory limit.
///
/// Tiny containers (`<= 64 MiB` cache memory) keep `memory / 8` so both tiers' worker stacks
/// and minimum region buffers fit cleanly. Larger workers deduct the baseline L2 fixed overhead
/// floor and allocate up to `3/8` of `cache_memory_bytes` per tier (`hot` + `scan` combined up
/// to `75%` of `cache_memory_bytes`), keeping L1 hot blocks proportional to node memory without
/// exceeding `cache_memory_bytes`.
fn default_container_l1_bytes(memory: usize) -> usize {
    (memory.saturating_sub(MIN_CONTAINER_L2_OVERHEAD_BYTES) / 2)
        .min((memory / 8).saturating_mul(3))
        .max(memory / 8)
}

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
        Self::for_host(&crate::object_store::default_host())
    }
}

impl CacheSettings {
    /// Resolve the disk budget when the directory is known. This reserved value
    /// also gives clients without a volume probe a finite budget just below 4 GiB.
    pub const AUTO_DISK_BYTES: u64 = u32::MAX as u64;

    pub fn for_host(host: &goose_ir::GlobalContext) -> Self {
        Self::for_container_with_parallelism(
            host.memory_capacity_bytes(),
            Some(host.available_parallelism()),
        )
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn for_container(limit: Option<usize>) -> Self {
        Self::for_container_with_parallelism(limit, None)
    }

    fn for_container_with_parallelism(limit: Option<usize>, parallelism: Option<usize>) -> Self {
        // Below 256 MiB allow the two tiers enough room for their worker stacks.
        // Keep the unknown-host (`None`) default conservative (`32 MiB` L1 out of `256 MiB`)
        // so callers overriding only `cache_memory_bytes` (e.g. `96 MiB`) via struct-update
        // syntax `..Default::default()` still leave room for both tiers' L2 fixed overhead.
        let (memory, l1) = match limit {
            Some(n) => {
                let memory = (n / 8).max((n / 4).min(32 << 20));
                (memory, default_container_l1_bytes(memory))
            }
            None => (256 << 20, 32 << 20),
        };
        let mut settings = Self {
            cache_dir: None,
            cache_dir_detected: false,
            cache_disk_bytes: Self::AUTO_DISK_BYTES,
            cache_memory_bytes: memory,
            cache_l1_bytes: l1,
            // L1 entries include key and allocation overhead under a 256 KiB cap.
            cache_block_bytes: 128 << 10,
        };
        // In a tiny container even one worker per cache I/O queue may not fit.
        // Keep ordinary scans available without installing the optional object cache.
        if memory < 32 << 20 {
            let fits = match parallelism {
                Some(p) => settings.configs_for(p).is_ok(),
                None => settings.configs().is_ok(),
            };
            if !fits {
                settings.set_memory_budget(0);
            }
        }
        settings
    }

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
                    return (!crate::local_io::memory_backed(&file).ok()?)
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

    pub fn detect_cache_dir_for_host(&mut self, host: &goose_ir::GlobalContext) -> bool {
        self.detect_cache_dir_with_for_host(host, &OsVolumeProbe)
    }

    /// [`Self::detect_cache_dir`] with volume capacities from `probe`.
    pub fn detect_cache_dir_with(&mut self, probe: &dyn SpillVolumeProbe) -> bool {
        self.detect_cache_dir_with_for_host(&crate::object_store::default_host(), probe)
    }

    pub fn detect_cache_dir_with_for_host(
        &mut self,
        host: &goose_ir::GlobalContext,
        probe: &dyn SpillVolumeProbe,
    ) -> bool {
        if self.cache_dir.is_some() || self.disabled() {
            return false;
        }
        self.cache_dir = instance_storage::detect(host, probe);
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

    pub fn validate_for_host(&self, host: &goose_ir::GlobalContext) -> exn::Result<(), IoError> {
        if self.cache_disk_bytes == 0 || (self.cache_memory_bytes == 0 && self.cache_l1_bytes == 0)
        {
            return Ok(());
        }
        self.configs_for_host(host).map(drop)
    }

    pub(crate) fn configs(&self) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        self.configs_for_host(&crate::object_store::default_host())
    }

    pub(crate) fn configs_for_host(
        &self,
        host: &goose_ir::GlobalContext,
    ) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        self.configs_for(host.available_parallelism())
    }

    pub(crate) fn configs_for(
        &self,
        parallelism: usize,
    ) -> exn::Result<(CacheConfig, CacheConfig), IoError> {
        self.configs_at(self.cache_dir.as_deref(), parallelism)
    }

    pub(crate) fn configs_at(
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
        let hot_ceiling = self.cache_l1_bytes + overhead / 2;
        let hot = Self {
            cache_block_bytes: hot_page,
            cache_disk_bytes: hot_disk,
            cache_memory_bytes: hot_ceiling,
            ..self.clone()
        };
        let scan_disk = self
            .cache_disk_bytes
            .checked_sub(hot_disk)
            .ok_or_else(|| IoError::transport("Disk budget too small for cache regions"))?;
        let mut hot_cfg = hot.config(Duration::from_millis(200), parallelism)?;
        // When the scan tier can host an L1 (blocks <= 128 KiB and L1 enabled), reclaim unused
        // metadata-tier overhead above `hot`'s actual minimum memory + foreground headroom so
        // the scan tier can devote the bulk of remaining `cache_memory_bytes` to L1 hot blocks
        // after paying its exact L2 fixed overhead.
        let scan_l1_eligible = self.cache_block_bytes <= 128 << 10 && self.cache_l1_bytes > 0;
        let scan_memory = if scan_l1_eligible {
            let hot_headroom = (hot_cfg.minimum_memory_bytes() / 8).clamp(8 << 20, 64 << 20);
            let hot_read_workers = match hot_cfg.runtime().io_engine {
                cache2::IoEngineOptions::Posix(io) => io.read_workers,
                _ => 1,
            };
            let hot_worker_floor = hot_read_workers.saturating_mul(16 << 20);
            let hot_need = hot_cfg
                .minimum_memory_bytes()
                .saturating_add(hot_headroom)
                .max(hot_worker_floor)
                .min(hot_ceiling);
            if hot_need < hot_ceiling
                && let Ok(trimmed) = (Self {
                    cache_memory_bytes: hot_need,
                    ..hot.clone()
                })
                .config(Duration::from_millis(200), parallelism)
            {
                hot_cfg = trimmed;
            }
            self.cache_memory_bytes
                .saturating_sub(hot_cfg.runtime().managed_memory_limit_bytes)
        } else {
            overhead - overhead / 2
        };
        let scan_base = Self {
            cache_disk_bytes: scan_disk,
            cache_memory_bytes: scan_memory,
            cache_l1_bytes: 0,
            ..self.clone()
        };
        let scan_l2 = scan_base.config(Duration::from_secs(1), parallelism)?;
        if !scan_l1_eligible {
            return Ok((hot_cfg, scan_l2));
        }
        // Deduct exact L2 fixed overhead (index + region buffers + worker stacks) from
        // `scan_memory`, then allocate 75% of the remaining budget (up to `cache_l1_bytes`)
        // to the scan S3-FIFO L1, leaving 25% for L1 entry metadata and foreground read buffers.
        let min_scan_l1 = self.cache_block_bytes.saturating_mul(2);
        let available_for_l1 = scan_memory.saturating_sub(scan_l2.minimum_memory_bytes());
        let mut candidate_l1 = (available_for_l1 / 4 * 3).min(self.cache_l1_bytes);
        while candidate_l1 >= min_scan_l1 {
            if let Ok(scan_cfg) = (Self {
                cache_l1_bytes: candidate_l1,
                ..scan_base.clone()
            })
            .config(Duration::from_secs(1), parallelism)
            {
                return Ok((hot_cfg, scan_cfg));
            }
            candidate_l1 /= 2;
        }
        Ok((hot_cfg, scan_l2))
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
