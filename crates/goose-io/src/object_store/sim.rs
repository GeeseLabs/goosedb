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

use std::collections::HashMap;
use std::collections::VecDeque;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use asyncband::semaphore::Semaphore;
use bytes::Bytes;
use fastant::Instant;
use goose_ir::sample_bits;
use parking_lot::Mutex;
use parking_lot::RwLock;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::Length;

use crate::IoError;
use crate::object_store::BoxFuture;
use crate::object_store::ByteRange;
use crate::object_store::CoalesceOptions;
use crate::object_store::JoinAllResults;
use crate::object_store::ObjectStore;
use crate::object_store::ObjectStoreMetrics;
use crate::object_store::prepare_coalesced_requests;
use crate::object_store::reassemble_span_into_outputs;
use crate::pread::PreadFile;

const BYTES_PER_MB: f64 = 1_000_000.0;

#[inline]
fn unit_f64(seed: u64, salt: u64) -> f64 {
    let u = sample_bits(seed.wrapping_add(salt));
    ((u >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
}

async fn sleep_checked(duration: Duration, overflow_msg: &'static str) -> exn::Result<(), IoError> {
    if !duration.is_zero() {
        let deadline = tokio::time::Instant::now()
            .checked_add(duration)
            .ok_or_else(|| IoError::overflow(overflow_msg))?;
        tokio::time::sleep_until(deadline).await;
    }
    Ok(())
}

/// Configuration for `SimulatedObjectStore` modeling realistic cloud object-storage physics
/// (S3 / GCS / ADLS): per-GET TTFB + jitter + optional p99 tail, per-stream throughput cap,
/// and aggregate NIC bandwidth cap across all concurrent streams.
#[derive(Debug, Clone)]
pub struct SimulatedObjectStoreConfig {
    /// Base Time-To-First-Byte per GET request (milliseconds).
    pub ttfb_ms: f64,
    /// Uniform `[-jitter, +jitter]` TTFB jitter (milliseconds).
    pub ttfb_jitter_ms: f64,
    /// Optional extra p99 tail latency spike (milliseconds).
    pub p99_tail_ms: f64,
    /// Probability `[0.0, 1.0]` of injecting `p99_tail_ms` on a GET request.
    pub p99_prob: f64,
    /// Single-stream bandwidth cap in decimal MB/s (`1 MB = 1_000_000 bytes`, `<= 0` = unlimited).
    pub per_stream_mb_s: f64,
    /// Aggregate NIC bandwidth cap across all concurrent streams in decimal MB/s
    /// (e.g. `1250.0` = 10 Gbps; `<= 0` = unlimited).
    pub total_bandwidth_mb_s: f64,
    /// Maximum concurrent in-flight physical GET streams enforced via
    /// `asyncband::semaphore::Semaphore`.
    pub max_concurrency: usize,
    /// Optional in-memory byte-range cache (disabled by default for cold object-storage
    /// simulation).
    pub enable_cache: bool,
}

impl Default for SimulatedObjectStoreConfig {
    fn default() -> Self {
        Self {
            ttfb_ms: 30.0,
            ttfb_jitter_ms: 10.0,
            p99_tail_ms: 0.0,
            p99_prob: 0.0,
            per_stream_mb_s: 80.0,
            total_bandwidth_mb_s: 1250.0,
            max_concurrency: 256,
            enable_cache: false,
        }
    }
}

struct NicSchedule {
    available_at: tokio::time::Instant,
    waiters: VecDeque<Arc<ManualResetEvent>>,
}

/// Serializes NIC transfer reservations against one monotonic virtual clock.
pub struct AsyncTokenBucket {
    bytes_per_sec: f64,
    state: Mutex<NicSchedule>,
}

struct NicReservation<'a> {
    limiter: &'a AsyncTokenBucket,
    ready: Arc<ManualResetEvent>,
    end: Option<tokio::time::Instant>,
}

impl Drop for NicReservation<'_> {
    fn drop(&mut self) {
        let next = {
            let mut state = self.limiter.state.lock();
            let Some(index) = state
                .waiters
                .iter()
                .position(|w| Arc::ptr_eq(w, &self.ready))
            else {
                return;
            };
            state.waiters.remove(index);
            if index == 0 {
                if let Some(end) = self.end {
                    let transferred_until = end.min(tokio::time::Instant::now());
                    state.available_at = state.available_at.max(transferred_until);
                }
                state.waiters.front().cloned()
            } else {
                None
            }
        };
        if let Some(next) = next {
            next.set();
        }
    }
}

impl AsyncTokenBucket {
    pub fn new(total_bandwidth_mb_s: f64) -> Self {
        Self {
            bytes_per_sec: total_bandwidth_mb_s.max(0.0) * BYTES_PER_MB,
            state: Mutex::new(NicSchedule {
                available_at: tokio::time::Instant::now(),
                waiters: VecDeque::new(),
            }),
        }
    }

    pub async fn transfer(&self, bytes: usize) -> exn::Result<(), IoError> {
        if self.bytes_per_sec <= 0.0 || bytes == 0 {
            return Ok(());
        }
        let duration = Duration::try_from_secs_f64(bytes as f64 / self.bytes_per_sec)
            .map_err(|_| IoError::transport("Invalid simulated NIC transfer duration"))?;
        if duration.is_zero() {
            return Ok(());
        }
        let ready = Arc::new(ManualResetEvent::new());
        let arrival = {
            let mut state = self.state.lock();
            let arrival = tokio::time::Instant::now();
            if state.waiters.is_empty() {
                ready.set();
            }
            state.waiters.push_back(Arc::clone(&ready));
            arrival
        };
        let mut reservation = NicReservation {
            limiter: self,
            ready,
            end: None,
        };
        reservation.ready.wait().await;
        let end = {
            let state = self.state.lock();
            state
                .available_at
                .max(arrival)
                .checked_add(duration)
                .ok_or_else(|| IoError::overflow("Simulated NIC deadline overflow"))?
        };
        reservation.end = Some(end);
        tokio::time::sleep_until(end).await;
        Ok(())
    }
}

struct SimulatedObjectStoreInner {
    config: SimulatedObjectStoreConfig,
    files: RwLock<HashMap<PathBuf, (u64, PreadFile)>>,
    cache: RwLock<HashMap<(PathBuf, u64, u64, usize), Bytes>>,
    semaphore: Arc<Semaphore>,
    nic_limiter: AsyncTokenBucket,
    metrics: ObjectStoreMetrics,
    rng_counter: AtomicU64,
}

impl SimulatedObjectStoreInner {
    fn open_or_get_file(&self, path: &Path) -> exn::Result<(u64, PreadFile), IoError> {
        let (_, version) = crate::object_store::local::file_version(path)?;
        if let Some((stamp, f)) = self.files.read().get(path)
            && *stamp == version
        {
            return Ok((version, f.clone()));
        }
        let mut files = self.files.write();
        if let Some((stamp, f)) = files.get(path) {
            if *stamp == version {
                return Ok((version, f.clone()));
            }
            self.cache.write().retain(|(p, _, _, _), _| p != path);
        }
        let fd = std::fs::File::open(path).map_err(|e| IoError::transport(e.to_string()))?;
        let (_, stamp) = crate::object_store::local::file_handle_version(&fd)?;
        let opened = PreadFile::from_file(Arc::new(fd))?;
        files.insert(path.into(), (stamp, opened.clone()));
        Ok((stamp, opened))
    }

    #[inline]
    fn sample_ttfb(&self) -> exn::Result<Duration, IoError> {
        let base = self.config.ttfb_ms;
        let jitter_amp = self.config.ttfb_jitter_ms;
        let p99_tail = self.config.p99_tail_ms;
        let p99_prob = self.config.p99_prob;

        if base <= 0.0 && jitter_amp <= 0.0 && (p99_tail <= 0.0 || p99_prob <= 0.0) {
            return Ok(Duration::ZERO);
        }

        let seed = self.rng_counter.fetch_add(1, Ordering::Relaxed);
        let mut ms = base;
        if jitter_amp > 0.0 {
            let frac = unit_f64(seed, 0x1234_5678_9abc_def0);
            ms += (frac * 2.0 - 1.0) * jitter_amp;
        }
        if p99_tail > 0.0 && p99_prob > 0.0 && unit_f64(seed, 0xfedc_ba98_7654_3210) < p99_prob {
            ms += p99_tail;
        }
        if ms <= 0.0 {
            Ok(Duration::ZERO)
        } else {
            Duration::try_from_secs_f64(ms / 1000.0)
                .map_err(|_| exn::Exn::new(IoError::transport("Invalid simulated TTFB duration")))
        }
    }

    async fn execute_physical_get(
        self: Arc<Self>,
        path: PathBuf,
        start: u64,
        len: usize,
        count_as_requested: bool,
    ) -> exn::Result<Bytes, IoError> {
        if count_as_requested {
            self.metrics
                .bytes_requested
                .fetch_add(len as u64, Ordering::Relaxed);
        }
        if len == 0 {
            let (_, file) = self.open_or_get_file(&path)?;
            if start > file.len() {
                exn::bail!(IoError::transport(format!(
                    "Requested offset {start} beyond file length {}",
                    file.len()
                )));
            }
            return Ok(Bytes::new());
        }

        if self.config.enable_cache {
            let hit = crate::object_store::local::file_version(&path)
                .ok()
                .and_then(|(_, version)| {
                    self.cache
                        .read()
                        .get(&(path.clone(), version, start, len))
                        .cloned()
                });
            if let Some(bytes) = hit {
                self.metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(bytes);
            }
        }

        let t0 = Instant::now();
        let _permit = self.semaphore.acquire(1).await;
        let _inflight_guard = self.metrics.enter_inflight();

        self.metrics.get_requests.fetch_add(1, Ordering::Relaxed);

        // Phase 1: TTFB latency (no NIC payload bandwidth consumed yet)
        sleep_checked(self.sample_ttfb()?, "Simulated TTFB deadline overflow").await?;

        // Phase 2: Payload transfer governed by both per-stream BW cap and aggregate NIC cap
        let stream_wait = if self.config.per_stream_mb_s > 0.0 {
            Duration::try_from_secs_f64((len as f64) / (self.config.per_stream_mb_s * BYTES_PER_MB))
                .map_err(|_| IoError::transport("Invalid simulated stream transfer duration"))?
        } else {
            Duration::ZERO
        };
        tokio::try_join!(
            sleep_checked(stream_wait, "Simulated stream deadline overflow"),
            self.nic_limiter.transfer(len)
        )?;

        // Read from the current file after the simulated network delay.
        let (version, file) = self.open_or_get_file(&path)?;
        let bytes = file.get_bytes(start, len).map_err(|e| {
            IoError::transport(format!(
                "SimulatedObjectStore read {} [{start}..+{len}): {e}",
                path.display()
            ))
        })?;

        self.metrics
            .bytes_transferred
            .fetch_add(bytes.len() as u64, Ordering::Relaxed);
        self.metrics
            .io_wait_ns
            .fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);

        if self.config.enable_cache {
            let mut guard = self.cache.write();
            guard.insert((path, version, start, len), bytes.clone());
        }

        Ok(bytes)
    }
}

/// Realistic cloud object-storage simulator backed by local Parquet files (`PreadFile` cache).
#[derive(Clone)]
pub struct SimulatedObjectStore {
    inner: Arc<SimulatedObjectStoreInner>,
}

impl SimulatedObjectStore {
    pub fn new(config: SimulatedObjectStoreConfig) -> Self {
        let max_conc = config.max_concurrency.clamp(1, 1_048_576);
        let nic_limiter = AsyncTokenBucket::new(config.total_bandwidth_mb_s);
        Self {
            inner: Arc::new(SimulatedObjectStoreInner {
                config,
                files: RwLock::new(HashMap::new()),
                cache: RwLock::new(HashMap::new()),
                semaphore: Arc::new(Semaphore::new(max_conc)),
                nic_limiter,
                metrics: ObjectStoreMetrics::new(),
                rng_counter: AtomicU64::new(1),
            }),
        }
    }

    pub fn config(&self) -> &SimulatedObjectStoreConfig {
        &self.inner.config
    }
}

impl ObjectStore for SimulatedObjectStore {
    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move { crate::object_store::local::file_version(Path::new(key)).map(Some) })
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        let inner = Arc::clone(&self.inner);
        let path_buf = PathBuf::from(key);
        Box::pin(async move {
            let (_, file) = inner.open_or_get_file(&path_buf)?;
            Ok(file.len())
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        let inner = Arc::clone(&self.inner);
        let path_buf = PathBuf::from(key);
        Box::pin(async move { inner.execute_physical_get(path_buf, start, len, true).await })
    }

    fn get_ranges_coalesced<'a>(
        &'a self,
        key: &'a str,
        ranges: &'a [ByteRange],
        opts: CoalesceOptions,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        let inner = Arc::clone(&self.inner);
        let path_buf = PathBuf::from(key);
        let ranges_vec = ranges.to_vec();
        Box::pin(async move {
            if ranges_vec.is_empty() {
                return Ok(Vec::new());
            }
            let mut outputs = vec![Bytes::new(); ranges_vec.len()];
            let Some(plan) =
                prepare_coalesced_requests(&ranges_vec, opts, Some(&inner.metrics), true)?
            else {
                return Ok(outputs);
            };
            let meta: Vec<(usize, u64)> = plan
                .requests
                .iter()
                .map(|&(span_idx, _, s_start, _)| (span_idx, s_start))
                .collect();
            let futs: Vec<BoxFuture<'static, exn::Result<Bytes, IoError>>> = plan
                .requests
                .into_iter()
                .map(|(_, _, s_start, s_len)| {
                    let inner_c = Arc::clone(&inner);
                    let p_c = path_buf.clone();
                    Box::pin(async move {
                        inner_c
                            .execute_physical_get(p_c, s_start, s_len, false)
                            .await
                    }) as BoxFuture<'static, _>
                })
                .collect();
            let buffers = JoinAllResults::new(futs).await?;
            let mut per_span: Vec<Vec<(u64, Bytes)>> = vec![Vec::new(); plan.spans.len()];
            for ((span_idx, s_start), buf) in meta.into_iter().zip(buffers) {
                per_span[span_idx].push((s_start, buf));
            }
            for (span, stripes) in plan.spans.iter().zip(&per_span) {
                reassemble_span_into_outputs(span, stripes, &mut outputs)?;
            }

            Ok(outputs)
        })
    }

    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        Some(&self.inner.metrics)
    }
}
