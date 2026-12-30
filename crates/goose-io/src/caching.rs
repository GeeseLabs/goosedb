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

mod instance_storage;
pub(crate) mod leases;
pub(crate) mod origins;
pub(crate) mod refill;
mod settings;
mod suffix;

use std::collections::BTreeMap;
use std::future::Future;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use cache2::CacheConfig;
use cache2::Error as CacheError;
use cache2::ErrorKind as CacheErrorKind;
use fastant::Instant;
use goose_ir::ErrorCode;
pub(crate) use leases::CacheCircuitBreaker;
use leases::DEFAULT_CIRCUIT_BREAKER_COOLDOWN;
use leases::DEFAULT_CIRCUIT_BREAKER_THRESHOLD;
pub(crate) use leases::Flight;
pub(crate) use leases::Flights;
pub(crate) use leases::LazyTier;
pub(crate) use leases::Leader;
pub(crate) use leases::LeaseKey;
use leases::LeaseProbe;
use leases::MAX_LEASE_PATH_BYTES;
use leases::MAX_VERSION_LEASES;
pub(crate) use leases::RefillMode;
use leases::VersionLease;
use leases::VersionLeases;
pub(crate) use leases::evict_oldest_half;
use leases::invalidation_location;
use leases::probe_device_id;
use parking_lot::Mutex;
use refill::ScanRefill;
pub use settings::CacheHint;
pub use settings::CacheSettings;
pub use settings::CacheStats;
#[cfg(feature = "test-utils")]
pub(crate) use settings::FILL_BYTES_PER_SECOND_PER_SHARD;
#[cfg(feature = "test-utils")]
pub(crate) use settings::MAX_APPEND_SHARDS;
#[cfg(feature = "test-utils")]
pub(crate) use settings::MAX_CACHE_REGIONS;
#[cfg(feature = "test-utils")]
pub(crate) use settings::MAX_HOT_DISK_BYTES;
#[cfg(feature = "test-utils")]
pub(crate) use settings::MAX_REGION_BYTES;
#[cfg(feature = "test-utils")]
pub(crate) use settings::MIN_HOT_DISK_BYTES;
#[cfg(feature = "test-utils")]
pub(crate) use settings::REGIONS_PER_APPEND_SHARD;
#[cfg(feature = "test-utils")]
pub(crate) use settings::TARGET_CACHE_REGIONS;
pub(crate) use settings::is_transient_cache_error;
#[cfg(feature = "test-utils")]
pub(crate) use settings::region_bytes;

use crate::BoxFuture;
use crate::ByteRange;
use crate::CoalesceOptions;
use crate::IoError;
use crate::ObjectStore;
use crate::ObjectStoreMetrics;
use crate::object_store::JoinAllResults;
use crate::object_store::ObjectReadMetadata;
use crate::object_store::verify_pinned_ranges;

pub struct CachingObjectStore {
    host: Arc<goose_ir::GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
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

impl CachingObjectStore {
    pub async fn open(
        dir: &Path,
        settings: &CacheSettings,
        inner: Arc<dyn ObjectStore>,
    ) -> exn::Result<Self, IoError> {
        Self::open_for_host(goose_ir::GlobalContext::current(), dir, settings, inner).await
    }

    pub async fn open_for_host(
        host: Arc<goose_ir::GlobalContext>,
        dir: &Path,
        settings: &CacheSettings,
        inner: Arc<dyn ObjectStore>,
    ) -> exn::Result<Self, IoError> {
        let parallelism = host.available_parallelism();
        Self::open_configured(
            host,
            dir,
            settings,
            settings.configs_at(Some(dir), parallelism)?,
            inner,
        )
    }

    /// Opens the tiers with configurations already derived from `settings`, so tests can
    /// pick the host parallelism that shapes them.
    pub(crate) fn open_configured(
        host: Arc<goose_ir::GlobalContext>,
        dir: &Path,
        settings: &CacheSettings,
        (meta_config, data_config): (CacheConfig, CacheConfig),
        inner: Arc<dyn ObjectStore>,
    ) -> exn::Result<Self, IoError> {
        let io = crate::IoGlobalContext::of(&host);
        let refill_bytes = (data_config.runtime().managed_memory_limit_bytes / 4)
            .min(16 << 20)
            .max(settings.cache_block_bytes);
        let origins = Arc::new(origins::CacheOrigins::default());
        origins.attach(&inner);
        let device_id = probe_device_id(dir);
        Ok(Self {
            circuit_breaker: Arc::new(CacheCircuitBreaker::new(
                Arc::clone(&host),
                DEFAULT_CIRCUIT_BREAKER_THRESHOLD,
                DEFAULT_CIRCUIT_BREAKER_COOLDOWN,
            )),
            hot: Arc::new(LazyTier::new(
                Arc::clone(&io),
                dir.join("metadata.cache"),
                meta_config,
            )),
            scan: Arc::new(LazyTier::new(
                Arc::clone(&io),
                dir.join("blocks.cache"),
                data_config,
            )),
            host,
            io,
            origins,
            allow_scan_fill: true,
            inner,
            block: settings.cache_block_bytes,
            flights: Arc::new(Mutex::default()),
            leases: Arc::new(Mutex::default()),
            refill: Arc::new(ScanRefill::new(refill_bytes)),
            bypasses: Arc::new(0.into()),
            fills_suspended: Arc::new(AtomicBool::new(false)),
            cache_device_id: Arc::new(AtomicU64::new(device_id)),
        })
    }

    /// Configures custom disk-error circuit breaker policy for deterministic testing.
    pub fn with_circuit_breaker(mut self, threshold: u32, cooldown: Duration) -> Self {
        self.circuit_breaker = Arc::new(CacheCircuitBreaker::new(
            Arc::clone(&self.host),
            threshold,
            cooldown,
        ));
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
            host: Arc::clone(&self.host),
            io: Arc::clone(&self.io),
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
        crate::object_store::before_deadline(
            crate::object_store::io_deadline(),
            self.io.read(self.inner.as_ref(), bytes, read),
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
                    .await;
            }
            Ok((version, leased))
        };
        // An old observation is enough to look up blocks. Confirm hits once, but
        // never use a previous observation as the opening probe for a new fill.
        let guess = pinned
            .is_none()
            .then(|| self.inspect_lease(obj_key, namespace).1)
            .flatten()
            .filter(|metadata| {
                required_end <= metadata.length && ranges.iter().any(|range| range.len > 0)
            });
        let guessed = guess.is_some();
        let observed = match guess {
            Some(metadata) => Ok((Some(metadata), true)),
            None => probe.await,
        };
        let (length, version, reused) = match observed {
            Ok((actual, _)) if pinned.is_some_and(|expected| actual != Some(expected)) => {
                exn::bail!(IoError::cas_conflict("Object changed during a pinned read"));
            }
            Ok((
                Some(ObjectReadMetadata {
                    length,
                    version: Some(version),
                }),
                reused,
            )) => (length, version, reused),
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
                // Recheck a lease or guess before any GET: a replacement may
                // otherwise be restored by the time the final probe runs.
                if pinned.is_none()
                    && reused
                    && !self
                        .confirm_version(obj_key, namespace, length, version)
                        .await?
                {
                    if guessed {
                        return Ok(None);
                    }
                    exn::bail!(IoError::cas_conflict("Object changed before cache fill"));
                }
                // Local reads must also verify the opened descriptor, not just the path.
                let snapshot = (pinned.is_some() || self.inner.supports_local_replay()).then_some(
                    ObjectReadMetadata {
                        length,
                        version: Some(version),
                    },
                );
                let read = match snapshot {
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
                if snapshot.is_none()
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
                        && crate::object_store::IoRequestContext::for_poll()
                            .await
                            .deadline
                            .remaining_ms()
                            != Some(0) =>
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
pub fn process_stats_in(io: &crate::IoGlobalContext) -> Option<CacheStats> {
    let cache = process_cache_in(io)?;
    ObjectStoreMetrics::snapshot_for(cache.as_ref()).1
}
pub fn process_cache() -> Option<Arc<CachingObjectStore>> {
    process_cache_in(&crate::IoGlobalContext::current())
}
pub fn process_cache_in(io: &crate::IoGlobalContext) -> Option<Arc<CachingObjectStore>> {
    io.object_cache.read().clone()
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
    wrap_stage_cache(inner, false)
}

pub fn wrap_with_process_cache_in(
    io: &crate::IoGlobalContext,
    inner: Arc<dyn ObjectStore>,
) -> Arc<dyn ObjectStore> {
    wrap_stage_cache_in(io, inner, false)
}

pub fn wrap_stage_cache(
    inner: Arc<dyn ObjectStore>,
    replay_off_owner: bool,
) -> Arc<dyn ObjectStore> {
    match process_cache() {
        Some(cache) => cache.view(inner, cache.allow_scan_fill && !replay_off_owner),
        None => inner,
    }
}

pub fn wrap_stage_cache_in(
    io: &crate::IoGlobalContext,
    inner: Arc<dyn ObjectStore>,
    replay_off_owner: bool,
) -> Arc<dyn ObjectStore> {
    match process_cache_in(io) {
        Some(cache) => cache.view(inner, cache.allow_scan_fill && !replay_off_owner),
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
    let context = Arc::clone(&cache.io);
    install_process_cache_in(&context, cache)
}
pub fn install_process_cache_in(
    context: &crate::IoGlobalContext,
    cache: Arc<CachingObjectStore>,
) -> exn::Result<(), IoError> {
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
    close_process_cache_in(&crate::IoGlobalContext::current()).await
}
pub async fn close_process_cache_in(context: &crate::IoGlobalContext) -> exn::Result<(), IoError> {
    let cache = context.object_cache.write().take();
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
    let io = Arc::clone(&cache.io);
    let store: Arc<dyn ObjectStore> = cache;
    hot_reader_from_store_in(io, &store, &path.to_string_lossy())
}
pub fn hot_reader_in(
    io: &Arc<crate::IoGlobalContext>,
    path: &Path,
) -> exn::Result<Box<dyn Read>, IoError> {
    let Some(cache) = process_cache_in(io) else {
        return crate::local_io::AdmittedFile::open_in(io, path)
            .map(|f| Box::new(f) as Box<dyn Read>)
            .map_err(|e| exn::Exn::new(crate::local_access_error(path, e)));
    };
    let store: Arc<dyn ObjectStore> = cache;
    hot_reader_from_store_in(Arc::clone(io), &store, &path.to_string_lossy())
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
pub fn hot_reader_from_store_in(
    io: Arc<crate::IoGlobalContext>,
    store: &Arc<dyn ObjectStore>,
    key: &str,
) -> exn::Result<Box<dyn Read>, IoError> {
    let length = crate::object_store::admitted_file_len(store, key)?;
    let reader = crate::CachedObjectReader::new_in(io, Arc::clone(store), key.to_owned())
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
