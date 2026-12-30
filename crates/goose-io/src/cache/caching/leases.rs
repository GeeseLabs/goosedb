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

//! Single-flight fill coordination, version leases, lazy disk-tier opening, and disk-error
//! circuit breaking for [`crate::caching::CachingObjectStore`].

use std::collections::HashMap;
use std::fs::File;
#[cfg(unix)]
use std::os::unix::fs::DirBuilderExt;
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
use cache2::ErrorKind as CacheErrorKind;
use fastant::Instant;
use goose_ir::ErrorCode;
use parking_lot::Mutex;

use crate::IoError;
use crate::IoGlobalContext;
use crate::object_store::ObjectReadMetadata;
use crate::spill::volume::OsVolumeProbe;
use crate::spill::volume::SpillVolumeProbe;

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

#[derive(Clone, Copy)]
pub enum RefillMode {
    Bypass,
    Optional,
    WorkingSet,
}

/// Upper bound on cached version leases. Each lease costs roughly a path plus 64 bytes, so the
/// cap keeps the map near a few MiB while covering tables with tens of thousands of files.
pub(crate) const MAX_VERSION_LEASES: usize = 32_768;
pub(crate) const MAX_LEASE_PATH_BYTES: usize = 4096;

pub(crate) struct LeaseProbe {
    pub(crate) key: LeaseKey,
    pub(crate) ttl: Duration,
    pub(crate) sampled: Instant,
    pub(crate) generation: u64,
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
pub(crate) struct VersionLeases {
    pub(crate) entries: HashMap<LeaseKey, VersionLease>,
    pub(crate) generation: u64,
}

pub(crate) fn invalidation_location(key: &str) -> String {
    if crate::is_remote_uri(key) {
        let uri = crate::canonicalize_remote_uri(key).unwrap_or_else(|_| key.to_owned());
        crate::redact_uri(&uri)
    } else {
        key.to_owned()
    }
}

pub struct LazyTier {
    io: Arc<IoGlobalContext>,
    pub(crate) read_admission_fallbacks: AtomicU64,
    pub(crate) path: PathBuf,
    pub config: CacheConfig,
    pub(crate) persisted: asyncband::once::OnceCell<bool>,
    pub(crate) device: OnceLock<crate::local_io::Device>,
    pub opened: OnceLock<(Cache, crate::local_io::IoMemoryCharge)>,
    pub opening: Arc<asyncband::mutex::Mutex<()>>,
    pub(crate) closed: AtomicBool,
}

async fn open_cache(
    handle: tokio::runtime::Handle,
    path: PathBuf,
    config: CacheConfig,
) -> exn::Result<Cache, IoError> {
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

impl LazyTier {
    pub fn new(io: Arc<IoGlobalContext>, path: PathBuf, config: CacheConfig) -> Self {
        Self {
            io,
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
        dirs.mode(0o700);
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
            .get_or_init(|| crate::local_io::Device::for_file_in(&self.io, &metadata))
            .clone();
        let budget = goose_vector::ContainerMemory::current();
        let mut bytes = self.config.runtime().managed_memory_limit_bytes;
        // Only Linux detects tmpfs/ramfs. Opening a directory as a regular
        // file fails on Windows and would disable the entire cache tier.
        if cfg!(target_os = "linux") && budget.is_some() {
            let dir = File::open(parent).map_err(|e| crate::local_access_error(parent, e))?;
            if crate::local_io::memory_backed(&dir)
                .map_err(|e| crate::local_access_error(parent, e))?
            {
                bytes = bytes.saturating_add(
                    usize::try_from(self.config.storage().peak_disk_bytes()).unwrap_or(usize::MAX),
                );
            }
        }
        let mut charge = crate::local_io::IoMemoryCharge::new(budget);
        charge.grow_to(bytes, "Object cache")?;
        // A cancelled read may drop its waiter while cache recovery is doing blocking I/O.
        // The task owns the lock through publication so a retry cannot race that recovery.
        let tier = Arc::clone(self);
        let handle = self.io.runtime().handle().clone();
        let request = crate::object_store::IoRequestContext::for_poll().await;
        request
            .spawn_io(async move {
                let _opening = opening;
                let _permit = device.acquire_async(0).await?;
                let cache = open_cache(handle, tier.path.clone(), tier.config.clone()).await?;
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

pub(crate) const DEFAULT_CIRCUIT_BREAKER_THRESHOLD: u32 = 3;
pub(crate) const DEFAULT_CIRCUIT_BREAKER_COOLDOWN: Duration = Duration::from_secs(30);

struct CircuitBreakerState {
    consecutive_failures: u32,
    open_until_ns: u64,
    next_probe_epoch: u64,
    active_probe_epoch: Option<u64>,
}

pub(crate) struct CacheCircuitBreaker {
    host: Arc<goose_ir::GlobalContext>,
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
    pub(crate) fn new(
        host: Arc<goose_ir::GlobalContext>,
        threshold: u32,
        cooldown: Duration,
    ) -> Self {
        Self {
            host,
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
        self.host.monotonic_ns() < open_until_ns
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
        if self.host.monotonic_ns() < state.open_until_ns {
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
        let now_ns = self.host.monotonic_ns();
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

pub(crate) fn probe_device_id(dir: &Path) -> u64 {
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
