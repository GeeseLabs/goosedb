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

//! Three-tier shuffle reservoir controller with dual-watermark hysteresis (`65%` high / `45%` low)
//! and adaptive bounded local-disk + S3 write slots (`C_local` / `C_s3`).
//!
//! Refines `formal/memory-protocol/LeanMemoryProtocol/ShuffleProtocol.lean`:
//! - **Memory reservoir**: admits hot chunks while `mem_used <= mem_limit`, opens the drain gate at
//!   `>= 65%`, and keeps draining until `mem_used <= 45%` (preventing threshold oscillation).
//! - **Work-conserving slot router**: drains largest unconsumed partitions in bounded blocks (up to
//!   `5 MiB`), preferring local spill disk when topology is direct, disk is healthy and `< 80%`
//!   full, and `q_local < C_local`; immediately overflowing to S3 when local slots are saturated,
//!   disk is `>= 80%` or hit `ENOSPC`, or topology includes a tunnel worker; and applying natural
//!   backpressure when both slot queues are full.
//! - **Zero-overhead trace export**: deterministic trace recording compiles exclusively under
//!   `#[cfg(feature = "test-utils")]` (0 bytes, 0 branches in release builds).

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::GlobalContext;
use parking_lot::Condvar;
use parking_lot::Mutex;

/// High-watermark percentage opening the shuffle memory drain gate (`65%`).
pub const SHUFFLE_HIGH_WATERMARK_PCT: usize = 65;

/// Low-watermark percentage closing the shuffle memory drain gate (`45%`).
pub const SHUFFLE_LOW_WATERMARK_PCT: usize = 45;

/// Local spill disk utilization percentage above which blocks overflow to S3 (`80%`).
pub const SHUFFLE_LOCAL_DISK_CAP_PCT: u64 = 80;

/// Target block size drained from the largest unconsumed hot partition (`5 MiB`).
pub const DEFAULT_DRAIN_BLOCK_BYTES: usize = 5 * 1024 * 1024;

/// Minimum drain block size on tightly constrained worker pools (`32 KiB`).
pub const MIN_DRAIN_BLOCK_BYTES: usize = 32 * 1024;

/// Configuration for a worker's three-tier shuffle reservoir.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShuffleReservoirConfig {
    pub mem_limit: usize,
    pub high_watermark: usize,
    pub low_watermark: usize,
    pub drain_block_bytes: usize,
    pub disk_cap: u64,
    pub local_slots: usize,
    pub s3_slots: usize,
}

impl ShuffleReservoirConfig {
    /// Derives dual watermarks and bidirectionally scaled `(C_local, C_s3)` write slots from the
    /// worker's shuffle pool limit, effective host/cgroup CPU cores, and memory envelope.
    pub fn for_host(pool_limit_bytes: usize) -> Self {
        let host = GlobalContext::current();
        let cores = host.available_parallelism().max(1);
        let host_mem = host.memory_capacity_bytes();
        let effective_mem = match (pool_limit_bytes == usize::MAX, host_mem) {
            (true, Some(mem)) => mem,
            (true, None) => 4usize << 30,
            (false, Some(mem)) => pool_limit_bytes.min(mem),
            (false, None) => pool_limit_bytes,
        };
        let cpu_local = cores.div_ceil(2).clamp(1, 64);
        let mem_local = (effective_mem / (64 << 20)).max(1);
        let local_slots = cpu_local.min(mem_local).max(1);

        let io_cap = goose_vector::io_scheduler::HostIoScheduler::current()
            .object_capacity()
            .div_ceil(2)
            .clamp(1, 128);
        let cpu_s3 = cores.saturating_mul(2).clamp(1, 128);
        let mem_s3 = (effective_mem / (64 << 20)).max(1);
        let s3_slots = cpu_s3.min(mem_s3).min(io_cap).max(1);

        Self::with_limits(pool_limit_bytes, u64::MAX, local_slots, s3_slots)
    }

    /// Builds an explicit reservoir configuration (guaranteed `0 < low < high <= mem_limit` when
    /// `mem_limit >= 4`, and positive slot counts).
    pub fn with_limits(
        mem_limit: usize,
        disk_cap: u64,
        local_slots: usize,
        s3_slots: usize,
    ) -> Self {
        let mem_limit = mem_limit.max(4);
        let (high_watermark, low_watermark) = if mem_limit == usize::MAX {
            (usize::MAX, usize::MAX / 2)
        } else {
            let high = (mem_limit / 100)
                .saturating_mul(SHUFFLE_HIGH_WATERMARK_PCT)
                .saturating_add((mem_limit % 100).saturating_mul(SHUFFLE_HIGH_WATERMARK_PCT) / 100)
                .clamp(2, mem_limit);
            let low = (mem_limit / 100)
                .saturating_mul(SHUFFLE_LOW_WATERMARK_PCT)
                .saturating_add((mem_limit % 100).saturating_mul(SHUFFLE_LOW_WATERMARK_PCT) / 100)
                .clamp(1, high.saturating_sub(1));
            (high, low)
        };
        let drain_block_bytes = if mem_limit == usize::MAX {
            DEFAULT_DRAIN_BLOCK_BYTES
        } else {
            (mem_limit / 16).clamp(MIN_DRAIN_BLOCK_BYTES, DEFAULT_DRAIN_BLOCK_BYTES)
        };
        Self {
            mem_limit,
            high_watermark,
            low_watermark,
            drain_block_bytes,
            disk_cap,
            local_slots: local_slots.max(1),
            s3_slots: s3_slots.max(1),
        }
    }
}

/// Outcome of requesting hot-memory admission for an incoming shuffle chunk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitOutcome {
    Admitted,
    GateOpened,
    Backpressure,
}

/// Route selected by the bounded-slot work-conserving drain router.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainRoute {
    Local,
    S3,
    Backpressure,
}

/// Process-wide atomic telemetry for the three-tier shuffle reservoir and deferred cleanup queue,
/// exposed on `/metrics`.
#[derive(Debug, Default)]
pub struct ShuffleReservoirMetrics {
    pub mem_bytes: AtomicUsize,
    pub inflight_local_slots: AtomicUsize,
    pub inflight_s3_slots: AtomicUsize,
    pub local_spill_bytes_total: AtomicU64,
    pub s3_overflow_bytes_total: AtomicU64,
    pub s3_overflow_blocks_total: AtomicU64,
    pub gate_opens_total: AtomicU64,
    pub backpressure_waits_total: AtomicU64,
    pub pending_cleanup_jobs: AtomicUsize,
    pub reconciled_cleanups_total: AtomicU64,
    pub coalesce_retries_total: AtomicU64,
}

/// Point-in-time snapshot of [`ShuffleReservoirMetrics`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShuffleReservoirMetricsSnapshot {
    pub mem_bytes: usize,
    pub inflight_local_slots: usize,
    pub inflight_s3_slots: usize,
    pub local_spill_bytes_total: u64,
    pub s3_overflow_bytes_total: u64,
    pub s3_overflow_blocks_total: u64,
    pub gate_opens_total: u64,
    pub backpressure_waits_total: u64,
    pub pending_cleanup_jobs: usize,
    pub reconciled_cleanups_total: u64,
    pub coalesce_retries_total: u64,
}

impl ShuffleReservoirMetricsSnapshot {
    /// Accumulates another host/worker snapshot into this cluster aggregate.
    pub fn merge_add(&mut self, other: &Self) {
        self.mem_bytes = self.mem_bytes.saturating_add(other.mem_bytes);
        self.inflight_local_slots = self
            .inflight_local_slots
            .saturating_add(other.inflight_local_slots);
        self.inflight_s3_slots = self
            .inflight_s3_slots
            .saturating_add(other.inflight_s3_slots);
        self.local_spill_bytes_total = self
            .local_spill_bytes_total
            .saturating_add(other.local_spill_bytes_total);
        self.s3_overflow_bytes_total = self
            .s3_overflow_bytes_total
            .saturating_add(other.s3_overflow_bytes_total);
        self.s3_overflow_blocks_total = self
            .s3_overflow_blocks_total
            .saturating_add(other.s3_overflow_blocks_total);
        self.gate_opens_total = self.gate_opens_total.saturating_add(other.gate_opens_total);
        self.backpressure_waits_total = self
            .backpressure_waits_total
            .saturating_add(other.backpressure_waits_total);
        self.pending_cleanup_jobs = self
            .pending_cleanup_jobs
            .saturating_add(other.pending_cleanup_jobs);
        self.reconciled_cleanups_total = self
            .reconciled_cleanups_total
            .saturating_add(other.reconciled_cleanups_total);
        self.coalesce_retries_total = self
            .coalesce_retries_total
            .saturating_add(other.coalesce_retries_total);
    }
}

impl ShuffleReservoirMetrics {
    pub fn snapshot(&self) -> ShuffleReservoirMetricsSnapshot {
        ShuffleReservoirMetricsSnapshot {
            mem_bytes: self.mem_bytes.load(Ordering::Relaxed),
            inflight_local_slots: self.inflight_local_slots.load(Ordering::Relaxed),
            inflight_s3_slots: self.inflight_s3_slots.load(Ordering::Relaxed),
            local_spill_bytes_total: self.local_spill_bytes_total.load(Ordering::Relaxed),
            s3_overflow_bytes_total: self.s3_overflow_bytes_total.load(Ordering::Relaxed),
            s3_overflow_blocks_total: self.s3_overflow_blocks_total.load(Ordering::Relaxed),
            gate_opens_total: self.gate_opens_total.load(Ordering::Relaxed),
            backpressure_waits_total: self.backpressure_waits_total.load(Ordering::Relaxed),
            pending_cleanup_jobs: self.pending_cleanup_jobs.load(Ordering::Relaxed),
            reconciled_cleanups_total: self.reconciled_cleanups_total.load(Ordering::Relaxed),
            coalesce_retries_total: self.coalesce_retries_total.load(Ordering::Relaxed),
        }
    }
}

/// Deterministic state machine refining `LeanMemoryProtocol/ShuffleProtocol.lean`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShuffleReservoirCore {
    pub cfg: ShuffleReservoirConfig,
    pub direct_topology: bool,
    pub local_disk_healthy: bool,
    pub s3_enabled: bool,
    pub draining: bool,
    pub hot_mem_bytes: usize,
    pub inflight_local_bytes: usize,
    pub inflight_s3_bytes: usize,
    pub q_local: usize,
    pub q_s3: usize,
    pub local_disk_used: u64,
    pub s3_committed_bytes: u64,
    pub gate_peak_mem: usize,
    pub drained_since_open: usize,
    pub local_blocks: u64,
    pub remote_blocks: u64,
    pub consumer_has_tunnel: bool,
    pub stage_has_tunnel: bool,
    pub attempt: u64,
    pub replays_local: u64,
    pub replays_remote_only: u64,
    pub pending_local_gc: u64,
    pub pending_s3_gc: u64,
    #[cfg(feature = "test-utils")]
    trace: Option<Vec<ShuffleTraceFrame>>,
}

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShuffleTraceEvent {
    Produce {
        bytes: usize,
    },
    DispatchDrain {
        block_bytes: usize,
    },
    CompleteLocal {
        block_bytes: usize,
        ok: bool,
    },
    CompleteS3 {
        block_bytes: usize,
        ok: bool,
    },
    ConsumeHot {
        bytes: usize,
    },
    SetTopology {
        direct: bool,
    },
    AdmitConsumer {
        is_tunnel: bool,
    },
    WorkerKill {
        has_local_loss: bool,
    },
    FinishOrCancelJob {
        local_delete_ok: bool,
        s3_delete_ok: bool,
    },
    ReconcileCleanup {
        local_available: bool,
        s3_available: bool,
    },
}

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShuffleTraceAction {
    Admitted,
    GateOpened,
    GateClosed,
    DispatchedLocal,
    DispatchedS3,
    Backpressure,
    LocalFailedFallback,
    Completed,
    TopologyUpdated,
    ConsumerAdmitted,
    ConsumerRejected,
    ReplayedLocal,
    RemoteZeroReplay,
    GcDeferred,
    GcClean,
    NoOp,
}

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShuffleStateSnapshot {
    pub cfg: ShuffleReservoirConfig,
    pub direct_topology: bool,
    pub local_disk_healthy: bool,
    pub s3_enabled: bool,
    pub draining: bool,
    pub hot_mem_bytes: usize,
    pub inflight_local_bytes: usize,
    pub inflight_s3_bytes: usize,
    pub q_local: usize,
    pub q_s3: usize,
    pub local_disk_used: u64,
    pub s3_committed_bytes: u64,
    pub gate_peak_mem: usize,
    pub drained_since_open: usize,
    pub local_blocks: u64,
    pub remote_blocks: u64,
    pub consumer_has_tunnel: bool,
    pub stage_has_tunnel: bool,
    pub attempt: u64,
    pub replays_local: u64,
    pub replays_remote_only: u64,
    pub pending_local_gc: u64,
    pub pending_s3_gc: u64,
}

#[cfg(feature = "test-utils")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShuffleTraceFrame {
    pub event: ShuffleTraceEvent,
    pub action: ShuffleTraceAction,
    pub post: ShuffleStateSnapshot,
}

impl ShuffleReservoirCore {
    pub fn new(
        cfg: ShuffleReservoirConfig,
        direct_topology: bool,
        local_disk_healthy: bool,
        s3_enabled: bool,
    ) -> Self {
        Self {
            cfg,
            direct_topology,
            local_disk_healthy,
            s3_enabled,
            draining: false,
            hot_mem_bytes: 0,
            inflight_local_bytes: 0,
            inflight_s3_bytes: 0,
            q_local: 0,
            q_s3: 0,
            local_disk_used: 0,
            s3_committed_bytes: 0,
            gate_peak_mem: 0,
            drained_since_open: 0,
            local_blocks: 0,
            remote_blocks: 0,
            consumer_has_tunnel: false,
            stage_has_tunnel: !direct_topology,
            attempt: 1,
            replays_local: 0,
            replays_remote_only: 0,
            pending_local_gc: 0,
            pending_s3_gc: 0,
            #[cfg(feature = "test-utils")]
            trace: None,
        }
    }

    pub fn mem_used(&self) -> usize {
        self.hot_mem_bytes
            .saturating_add(self.inflight_local_bytes)
            .saturating_add(self.inflight_s3_bytes)
    }

    pub fn disk_footprint(&self) -> u64 {
        self.local_disk_used
            .saturating_add(self.inflight_local_bytes as u64)
    }

    pub fn is_above_low_watermark(&self) -> bool {
        self.draining || self.mem_used() >= self.cfg.low_watermark
    }

    pub fn local_eligible(&self, block_bytes: usize, disk_over_80pct: bool) -> bool {
        self.direct_topology
            && !self.stage_has_tunnel
            && !self.consumer_has_tunnel
            && self.local_disk_healthy
            && !disk_over_80pct
            && self.disk_footprint().saturating_add(block_bytes as u64) <= self.cfg.disk_cap
            && self.q_local < self.cfg.local_slots
    }

    pub fn s3_eligible(&self) -> bool {
        self.s3_enabled && self.q_s3 < self.cfg.s3_slots
    }

    /// Admits `bytes` into hot shuffle memory if within `mem_limit`, opening the dual-watermark
    /// drain gate when `mem_used >= high_watermark`.
    pub fn produce(&mut self, bytes: usize) -> AdmitOutcome {
        if bytes == 0 {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::Produce { bytes },
                ShuffleTraceAction::NoOp,
            );
            return AdmitOutcome::Admitted;
        }
        let next_mem = self.mem_used().saturating_add(bytes);
        if next_mem > self.cfg.mem_limit {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::Produce { bytes },
                ShuffleTraceAction::Backpressure,
            );
            return AdmitOutcome::Backpressure;
        }
        self.hot_mem_bytes = self.hot_mem_bytes.saturating_add(bytes);
        if !self.draining && next_mem >= self.cfg.high_watermark {
            self.draining = true;
            self.gate_peak_mem = next_mem;
            self.drained_since_open = 0;
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::Produce { bytes },
                ShuffleTraceAction::GateOpened,
            );
            AdmitOutcome::GateOpened
        } else {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::Produce { bytes },
                ShuffleTraceAction::Admitted,
            );
            AdmitOutcome::Admitted
        }
    }

    /// Dispatches `block_bytes` from hot memory to an open local disk slot or S3 upload slot.
    pub fn dispatch_drain(&mut self, block_bytes: usize, disk_over_80pct: bool) -> DrainRoute {
        if !self.draining || block_bytes == 0 || block_bytes > self.hot_mem_bytes {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::DispatchDrain { block_bytes },
                ShuffleTraceAction::NoOp,
            );
            return DrainRoute::Backpressure;
        }
        if self.local_eligible(block_bytes, disk_over_80pct) {
            self.hot_mem_bytes -= block_bytes;
            self.inflight_local_bytes += block_bytes;
            self.q_local += 1;
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::DispatchDrain { block_bytes },
                ShuffleTraceAction::DispatchedLocal,
            );
            DrainRoute::Local
        } else if self.s3_eligible() {
            self.hot_mem_bytes -= block_bytes;
            self.inflight_s3_bytes += block_bytes;
            self.q_s3 += 1;
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::DispatchDrain { block_bytes },
                ShuffleTraceAction::DispatchedS3,
            );
            DrainRoute::S3
        } else {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::DispatchDrain { block_bytes },
                ShuffleTraceAction::Backpressure,
            );
            DrainRoute::Backpressure
        }
    }

    /// Completes an in-flight local disk drain block. Returns `true` if the drain gate closed.
    pub fn complete_local(&mut self, block_bytes: usize, ok: bool) -> bool {
        if self.q_local == 0 || block_bytes == 0 || block_bytes > self.inflight_local_bytes {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::CompleteLocal { block_bytes, ok },
                ShuffleTraceAction::NoOp,
            );
            return false;
        }
        self.q_local -= 1;
        self.inflight_local_bytes -= block_bytes;
        if ok {
            self.local_disk_used = self.local_disk_used.saturating_add(block_bytes as u64);
            self.local_blocks = self.local_blocks.saturating_add(1);
            if self.draining {
                self.drained_since_open = self.drained_since_open.saturating_add(block_bytes);
            }
            let closed = self.draining && self.mem_used() <= self.cfg.low_watermark;
            if closed {
                self.draining = false;
            }
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::CompleteLocal { block_bytes, ok },
                if closed {
                    ShuffleTraceAction::GateClosed
                } else {
                    ShuffleTraceAction::Completed
                },
            );
            closed
        } else {
            self.hot_mem_bytes = self.hot_mem_bytes.saturating_add(block_bytes);
            self.local_disk_healthy = false;
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::CompleteLocal { block_bytes, ok },
                ShuffleTraceAction::LocalFailedFallback,
            );
            false
        }
    }

    /// Completes an in-flight S3 upload drain block. Returns `true` if the drain gate closed.
    pub fn complete_s3(&mut self, block_bytes: usize, ok: bool) -> bool {
        if self.q_s3 == 0 || block_bytes == 0 || block_bytes > self.inflight_s3_bytes {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::CompleteS3 { block_bytes, ok },
                ShuffleTraceAction::NoOp,
            );
            return false;
        }
        self.q_s3 -= 1;
        self.inflight_s3_bytes -= block_bytes;
        if ok {
            self.s3_committed_bytes = self.s3_committed_bytes.saturating_add(block_bytes as u64);
            self.remote_blocks = self.remote_blocks.saturating_add(1);
            if self.draining {
                self.drained_since_open = self.drained_since_open.saturating_add(block_bytes);
            }
            let closed = self.draining && self.mem_used() <= self.cfg.low_watermark;
            if closed {
                self.draining = false;
            }
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::CompleteS3 { block_bytes, ok },
                if closed {
                    ShuffleTraceAction::GateClosed
                } else {
                    ShuffleTraceAction::Completed
                },
            );
            closed
        } else {
            self.hot_mem_bytes = self.hot_mem_bytes.saturating_add(block_bytes);
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::CompleteS3 { block_bytes, ok },
                ShuffleTraceAction::Completed,
            );
            false
        }
    }

    /// Releases `bytes` of hot memory (consumed by a pipelined reader or cleared on job teardown).
    pub fn consume_hot(&mut self, bytes: usize) -> bool {
        if bytes == 0 || bytes > self.hot_mem_bytes {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::ConsumeHot { bytes },
                ShuffleTraceAction::NoOp,
            );
            return false;
        }
        self.hot_mem_bytes -= bytes;
        if self.draining {
            self.drained_since_open = self.drained_since_open.saturating_add(bytes);
        }
        let closed = self.draining && self.mem_used() <= self.cfg.low_watermark;
        if closed {
            self.draining = false;
        }
        #[cfg(feature = "test-utils")]
        self.record_trace(
            ShuffleTraceEvent::ConsumeHot { bytes },
            if closed {
                ShuffleTraceAction::GateClosed
            } else {
                ShuffleTraceAction::Completed
            },
        );
        closed
    }

    pub fn set_topology(&mut self, direct: bool) -> bool {
        if direct {
            self.direct_topology = true;
            self.stage_has_tunnel = false;
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::SetTopology { direct },
                ShuffleTraceAction::TopologyUpdated,
            );
            true
        } else if self.local_blocks == 0 && self.q_local == 0 && self.inflight_local_bytes == 0 {
            self.direct_topology = false;
            self.stage_has_tunnel = true;
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::SetTopology { direct },
                ShuffleTraceAction::TopologyUpdated,
            );
            true
        } else {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::SetTopology { direct },
                ShuffleTraceAction::NoOp,
            );
            false
        }
    }

    pub fn admit_consumer(&mut self, is_tunnel: bool) -> bool {
        if is_tunnel && (self.local_blocks > 0 || self.q_local > 0) {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::AdmitConsumer { is_tunnel },
                ShuffleTraceAction::ConsumerRejected,
            );
            false
        } else {
            self.consumer_has_tunnel |= is_tunnel;
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::AdmitConsumer { is_tunnel },
                ShuffleTraceAction::ConsumerAdmitted,
            );
            true
        }
    }

    pub fn worker_kill(&mut self, has_local_loss: bool) -> bool {
        if self.local_blocks == 0 {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::WorkerKill { has_local_loss },
                ShuffleTraceAction::RemoteZeroReplay,
            );
            false
        } else if has_local_loss {
            self.attempt = self.attempt.saturating_add(1);
            self.replays_local = self.replays_local.saturating_add(1);
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::WorkerKill { has_local_loss },
                ShuffleTraceAction::ReplayedLocal,
            );
            true
        } else {
            #[cfg(feature = "test-utils")]
            self.record_trace(
                ShuffleTraceEvent::WorkerKill { has_local_loss },
                ShuffleTraceAction::NoOp,
            );
            false
        }
    }

    pub fn finish_or_cancel_job(&mut self, local_delete_ok: bool, s3_delete_ok: bool) -> bool {
        if !local_delete_ok {
            self.pending_local_gc = self.pending_local_gc.saturating_add(self.local_disk_used);
        }
        if !s3_delete_ok {
            self.pending_s3_gc = self.pending_s3_gc.saturating_add(self.s3_committed_bytes);
        }
        self.draining = false;
        self.hot_mem_bytes = 0;
        self.inflight_local_bytes = 0;
        self.inflight_s3_bytes = 0;
        self.q_local = 0;
        self.q_s3 = 0;
        self.local_disk_used = 0;
        self.s3_committed_bytes = 0;
        self.local_blocks = 0;
        self.remote_blocks = 0;
        let clean = self.pending_local_gc == 0 && self.pending_s3_gc == 0;
        #[cfg(feature = "test-utils")]
        self.record_trace(
            ShuffleTraceEvent::FinishOrCancelJob {
                local_delete_ok,
                s3_delete_ok,
            },
            if clean {
                ShuffleTraceAction::GcClean
            } else {
                ShuffleTraceAction::GcDeferred
            },
        );
        clean
    }

    pub fn reconcile_cleanup(&mut self, local_available: bool, s3_available: bool) -> bool {
        if local_available {
            self.pending_local_gc = 0;
        }
        if s3_available {
            self.pending_s3_gc = 0;
        }
        let clean = self.pending_local_gc == 0 && self.pending_s3_gc == 0;
        #[cfg(feature = "test-utils")]
        self.record_trace(
            ShuffleTraceEvent::ReconcileCleanup {
                local_available,
                s3_available,
            },
            if clean {
                ShuffleTraceAction::GcClean
            } else {
                ShuffleTraceAction::GcDeferred
            },
        );
        clean
    }

    #[cfg(feature = "test-utils")]
    pub fn snapshot(&self) -> ShuffleStateSnapshot {
        ShuffleStateSnapshot {
            cfg: self.cfg,
            direct_topology: self.direct_topology,
            local_disk_healthy: self.local_disk_healthy,
            s3_enabled: self.s3_enabled,
            draining: self.draining,
            hot_mem_bytes: self.hot_mem_bytes,
            inflight_local_bytes: self.inflight_local_bytes,
            inflight_s3_bytes: self.inflight_s3_bytes,
            q_local: self.q_local,
            q_s3: self.q_s3,
            local_disk_used: self.local_disk_used,
            s3_committed_bytes: self.s3_committed_bytes,
            gate_peak_mem: self.gate_peak_mem,
            drained_since_open: self.drained_since_open,
            local_blocks: self.local_blocks,
            remote_blocks: self.remote_blocks,
            consumer_has_tunnel: self.consumer_has_tunnel,
            stage_has_tunnel: self.stage_has_tunnel,
            attempt: self.attempt,
            replays_local: self.replays_local,
            replays_remote_only: self.replays_remote_only,
            pending_local_gc: self.pending_local_gc,
            pending_s3_gc: self.pending_s3_gc,
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn enable_trace(&mut self) {
        self.trace = Some(Vec::new());
    }

    #[cfg(feature = "test-utils")]
    pub fn take_trace(&mut self) -> Vec<ShuffleTraceFrame> {
        self.trace.take().unwrap_or_default()
    }

    #[cfg(feature = "test-utils")]
    fn record_trace(&mut self, event: ShuffleTraceEvent, action: ShuffleTraceAction) {
        let post = self.snapshot();
        if let Some(trace) = self.trace.as_mut() {
            trace.push(ShuffleTraceFrame {
                event,
                action,
                post,
            });
        }
    }
}

#[cfg(feature = "test-utils")]
fn format_state_json(s: &ShuffleStateSnapshot) -> String {
    format!(
        "{{\"cfg\":{{\"memLimit\":{},\"highWatermark\":{},\"lowWatermark\":{},\"diskCap\":{},\"localSlots\":{},\"s3Slots\":{}}},\"directTopology\":{},\"localDiskHealthy\":{},\"s3Enabled\":{},\"draining\":{},\"hotMemBytes\":{},\"inflightLocalBytes\":{},\"inflightS3Bytes\":{},\"qLocal\":{},\"qS3\":{},\"localDiskUsed\":{},\"s3CommittedBytes\":{},\"gatePeakMem\":{},\"drainedSinceOpen\":{},\"localBlocks\":{},\"remoteBlocks\":{},\"consumerHasTunnel\":{},\"stageHasTunnel\":{},\"attempt\":{},\"replaysLocal\":{},\"replaysRemoteOnly\":{},\"pendingLocalGc\":{},\"pendingS3Gc\":{}}}",
        s.cfg.mem_limit,
        s.cfg.high_watermark,
        s.cfg.low_watermark,
        s.cfg.disk_cap,
        s.cfg.local_slots,
        s.cfg.s3_slots,
        s.direct_topology,
        s.local_disk_healthy,
        s.s3_enabled,
        s.draining,
        s.hot_mem_bytes,
        s.inflight_local_bytes,
        s.inflight_s3_bytes,
        s.q_local,
        s.q_s3,
        s.local_disk_used,
        s.s3_committed_bytes,
        s.gate_peak_mem,
        s.drained_since_open,
        s.local_blocks,
        s.remote_blocks,
        s.consumer_has_tunnel,
        s.stage_has_tunnel,
        s.attempt,
        s.replays_local,
        s.replays_remote_only,
        s.pending_local_gc,
        s.pending_s3_gc,
    )
}

#[cfg(feature = "test-utils")]
fn format_event_json(e: &ShuffleTraceEvent) -> String {
    match *e {
        ShuffleTraceEvent::Produce { bytes } => format!("{{\"produce\":{{\"bytes\":{bytes}}}}}"),
        ShuffleTraceEvent::DispatchDrain { block_bytes } => {
            format!("{{\"dispatchDrain\":{{\"blockBytes\":{block_bytes}}}}}")
        }
        ShuffleTraceEvent::CompleteLocal { block_bytes, ok } => {
            format!("{{\"completeLocal\":{{\"blockBytes\":{block_bytes},\"ok\":{ok}}}}}")
        }
        ShuffleTraceEvent::CompleteS3 { block_bytes, ok } => {
            format!("{{\"completeS3\":{{\"blockBytes\":{block_bytes},\"ok\":{ok}}}}}")
        }
        ShuffleTraceEvent::ConsumeHot { bytes } => {
            format!("{{\"consumeHot\":{{\"bytes\":{bytes}}}}}")
        }
        ShuffleTraceEvent::SetTopology { direct } => {
            format!("{{\"setTopology\":{{\"direct\":{direct}}}}}")
        }
        ShuffleTraceEvent::AdmitConsumer { is_tunnel } => {
            format!("{{\"admitConsumer\":{{\"isTunnel\":{is_tunnel}}}}}")
        }
        ShuffleTraceEvent::WorkerKill { has_local_loss } => {
            format!("{{\"workerKill\":{{\"hasLocalLoss\":{has_local_loss}}}}}")
        }
        ShuffleTraceEvent::FinishOrCancelJob {
            local_delete_ok,
            s3_delete_ok,
        } => format!(
            "{{\"finishOrCancelJob\":{{\"localDeleteOk\":{local_delete_ok},\"s3DeleteOk\":{s3_delete_ok}}}}}"
        ),
        ShuffleTraceEvent::ReconcileCleanup {
            local_available,
            s3_available,
        } => format!(
            "{{\"reconcileCleanup\":{{\"localAvailable\":{local_available},\"s3Available\":{s3_available}}}}}"
        ),
    }
}

#[cfg(feature = "test-utils")]
fn format_action_json(a: ShuffleTraceAction) -> &'static str {
    match a {
        ShuffleTraceAction::Admitted => "\"admitted\"",
        ShuffleTraceAction::GateOpened => "\"gateOpened\"",
        ShuffleTraceAction::GateClosed => "\"gateClosed\"",
        ShuffleTraceAction::DispatchedLocal => "\"dispatchedLocal\"",
        ShuffleTraceAction::DispatchedS3 => "\"dispatchedS3\"",
        ShuffleTraceAction::Backpressure => "\"backpressure\"",
        ShuffleTraceAction::LocalFailedFallback => "\"localFailedFallback\"",
        ShuffleTraceAction::Completed => "\"completed\"",
        ShuffleTraceAction::TopologyUpdated => "\"topologyUpdated\"",
        ShuffleTraceAction::ConsumerAdmitted => "\"consumerAdmitted\"",
        ShuffleTraceAction::ConsumerRejected => "\"consumerRejected\"",
        ShuffleTraceAction::ReplayedLocal => "\"replayedLocal\"",
        ShuffleTraceAction::RemoteZeroReplay => "\"remoteZeroReplay\"",
        ShuffleTraceAction::GcDeferred => "\"gcDeferred\"",
        ShuffleTraceAction::GcClean => "\"gcClean\"",
        ShuffleTraceAction::NoOp => "\"noOp\"",
    }
}

/// Serializes an initial state snapshot and recorded [`ShuffleTraceFrame`] sequence into the
/// canonical JSONL schema accepted by `formal/memory-protocol` (`lake exe trace-verifier`).
#[cfg(feature = "test-utils")]
pub fn export_shuffle_trace_jsonl(
    initial: &ShuffleStateSnapshot,
    frames: &[ShuffleTraceFrame],
) -> String {
    let mut out = String::new();
    out.push_str("{\"protocol\":\"shuffle\",\"initial\":");
    out.push_str(&format_state_json(initial));
    out.push_str("}\n");
    for frame in frames {
        out.push_str("{\"event\":");
        out.push_str(&format_event_json(&frame.event));
        out.push_str(",\"action\":");
        out.push_str(format_action_json(frame.action));
        out.push_str(",\"post\":");
        out.push_str(&format_state_json(&frame.post));
        out.push_str("}\n");
    }
    out
}

/// Cooldown window before probing a previously unhealthy local spill volume again (30 s).
const LOCAL_DISK_RECOVERY_COOLDOWN_NS: u64 = 30_000_000_000;

/// Outcome passed when releasing a [`DrainSlotGuard`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SlotOutcome {
    Ok(u64),
    LocalDiskError,
    Aborted,
}

impl ShuffleReservoirCore {
    /// Production runtime entry point sharing the exact dual-watermark admission rule with
    /// [`Self::produce`], clamped against the pool's observed reserved bytes.
    pub(crate) fn admit_hot_runtime(
        &mut self,
        chunk_bytes: usize,
        pool_reserved_bytes: usize,
    ) -> bool {
        self.hot_mem_bytes = self.hot_mem_bytes.saturating_add(chunk_bytes);
        let mem = self.mem_used().max(pool_reserved_bytes);
        if !self.draining && mem >= self.cfg.high_watermark {
            self.draining = true;
            self.gate_peak_mem = mem;
            self.drained_since_open = 0;
            true
        } else {
            false
        }
    }

    /// Production runtime entry point sharing the exact low-watermark release rule with
    /// [`Self::consume_hot`].
    pub(crate) fn release_hot_runtime(&mut self, chunk_bytes: usize, pool_reserved_bytes: usize) {
        self.hot_mem_bytes = self.hot_mem_bytes.saturating_sub(chunk_bytes);
        let mem = self.mem_used().min(pool_reserved_bytes);
        if self.draining && mem <= self.cfg.low_watermark {
            self.draining = false;
        }
    }

    /// Production runtime slot selection reusing [`Self::local_eligible`] and
    /// [`Self::s3_eligible`]. When `has_s3` is `false`, `disk_over_80pct` is ignored so local
    /// spill falls back to the spill governor's true capacity rather than livelocking.
    pub(crate) fn acquire_drain_slot_runtime(
        &mut self,
        block_bytes: usize,
        has_local_spill: bool,
        disk_over_80pct: bool,
        has_s3: bool,
        from_hot: bool,
        force_drain: bool,
    ) -> DrainRoute {
        if force_drain && !self.draining {
            self.draining = true;
            self.gate_peak_mem = self.mem_used();
            self.drained_since_open = 0;
        }
        self.s3_enabled = has_s3;
        let effective_over_80 = has_s3 && disk_over_80pct;
        if has_local_spill && self.local_eligible(block_bytes, effective_over_80) {
            if from_hot {
                self.hot_mem_bytes = self.hot_mem_bytes.saturating_sub(block_bytes);
            }
            self.inflight_local_bytes = self.inflight_local_bytes.saturating_add(block_bytes);
            self.q_local += 1;
            DrainRoute::Local
        } else if self.s3_eligible() {
            if from_hot {
                self.hot_mem_bytes = self.hot_mem_bytes.saturating_sub(block_bytes);
            }
            self.inflight_s3_bytes = self.inflight_s3_bytes.saturating_add(block_bytes);
            self.q_s3 += 1;
            DrainRoute::S3
        } else {
            DrainRoute::Backpressure
        }
    }

    /// Production runtime completion sharing the exact slot/watermark accounting with
    /// [`Self::complete_local`] and [`Self::complete_s3`], distinguishing cancellation/abort
    /// (which never poisons local disk health) from real local disk I/O / `ENOSPC` failures.
    pub(crate) fn release_drain_slot_runtime(
        &mut self,
        route: DrainRoute,
        block_bytes: usize,
        outcome: SlotOutcome,
        pool_reserved_bytes: usize,
    ) {
        match route {
            DrainRoute::Local => {
                self.q_local = self.q_local.saturating_sub(1);
                self.inflight_local_bytes = self.inflight_local_bytes.saturating_sub(block_bytes);
                match outcome {
                    SlotOutcome::Ok(spilled_bytes) => {
                        self.local_disk_used = self.local_disk_used.saturating_add(spilled_bytes);
                        self.local_blocks = self.local_blocks.saturating_add(1);
                        if self.draining {
                            self.drained_since_open =
                                self.drained_since_open.saturating_add(block_bytes);
                        }
                    }
                    SlotOutcome::LocalDiskError => {
                        self.local_disk_healthy = false;
                    }
                    SlotOutcome::Aborted => {}
                }
            }
            DrainRoute::S3 => {
                self.q_s3 = self.q_s3.saturating_sub(1);
                self.inflight_s3_bytes = self.inflight_s3_bytes.saturating_sub(block_bytes);
                if let SlotOutcome::Ok(uploaded_bytes) = outcome {
                    self.s3_committed_bytes =
                        self.s3_committed_bytes.saturating_add(uploaded_bytes);
                    self.remote_blocks = self.remote_blocks.saturating_add(1);
                    if self.draining {
                        self.drained_since_open =
                            self.drained_since_open.saturating_add(block_bytes);
                    }
                }
            }
            DrainRoute::Backpressure => return,
        }
        let mem = self.mem_used().min(pool_reserved_bytes);
        if self.draining && mem <= self.cfg.low_watermark {
            self.draining = false;
        }
    }
}

struct ReservoirRuntimeState {
    core: ShuffleReservoirCore,
    local_disk_unhealthy_since_ns: Option<u64>,
}

/// RAII guard for one acquired local-disk or S3 write slot on [`WorkerShuffleReservoir`].
///
/// Guarantees that early returns, cancellations, dropped tasks, or unwinds always release
/// `q_local`/`q_s3` and `inflight_*_bytes` and wake blocked producers without poisoning
/// `local_disk_healthy`.
pub struct DrainSlotGuard {
    reservoir: Arc<WorkerShuffleReservoir>,
    pool: Arc<crate::MemoryPool>,
    route: DrainRoute,
    block_bytes: usize,
    settled: bool,
}

impl DrainSlotGuard {
    pub fn route(&self) -> DrainRoute {
        self.route
    }

    pub fn complete_ok(mut self, persisted_bytes: u64) {
        self.settled = true;
        self.reservoir.finish_slot(
            self.route,
            self.block_bytes,
            SlotOutcome::Ok(persisted_bytes),
            self.pool.reserved_bytes(),
        );
    }

    /// Releases a local write slot after a real local disk I/O / `ENOSPC` failure, marking the
    /// local volume unhealthy for the cooldown window so subsequent drains route straight to S3.
    pub fn complete_local_disk_error(mut self) {
        self.settled = true;
        self.reservoir.finish_slot(
            self.route,
            self.block_bytes,
            SlotOutcome::LocalDiskError,
            self.pool.reserved_bytes(),
        );
    }

    /// Releases a slot on cancellation, timeout, or non-disk error without poisoning local disk
    /// health.
    pub fn complete_aborted(mut self) {
        self.settled = true;
        self.reservoir.finish_slot(
            self.route,
            self.block_bytes,
            SlotOutcome::Aborted,
            self.pool.reserved_bytes(),
        );
    }
}

impl Drop for DrainSlotGuard {
    fn drop(&mut self) {
        if !self.settled {
            self.settled = true;
            self.reservoir.finish_slot(
                self.route,
                self.block_bytes,
                SlotOutcome::Aborted,
                self.pool.reserved_bytes(),
            );
        }
    }
}

/// Shared worker-level synchronization wrapper over [`ShuffleReservoirCore`] tracking global
/// bounded local/S3 write slots, dual-watermark drain state, and Prometheus gauges/counters.
pub struct WorkerShuffleReservoir {
    state: Mutex<ReservoirRuntimeState>,
    cv: Condvar,
    metrics: Arc<ShuffleReservoirMetrics>,
}

impl WorkerShuffleReservoir {
    pub fn new(cfg: ShuffleReservoirConfig, metrics: Arc<ShuffleReservoirMetrics>) -> Self {
        Self {
            state: Mutex::new(ReservoirRuntimeState {
                core: ShuffleReservoirCore::new(cfg, true, true, false),
                local_disk_unhealthy_since_ns: None,
            }),
            cv: Condvar::new(),
            metrics,
        }
    }

    pub fn config(&self) -> ShuffleReservoirConfig {
        self.state.lock().core.cfg
    }

    pub fn is_above_low_watermark(&self) -> bool {
        self.state.lock().core.is_above_low_watermark()
    }

    pub fn is_draining(&self) -> bool {
        self.state.lock().core.draining
    }

    pub fn has_inflight_slots(&self) -> bool {
        let st = self.state.lock();
        st.core.q_local > 0 || st.core.q_s3 > 0
    }

    pub fn inflight_slot_counts(&self) -> (usize, usize) {
        let st = self.state.lock();
        (st.core.q_local, st.core.q_s3)
    }

    pub fn local_disk_healthy(&self) -> bool {
        self.state.lock().core.local_disk_healthy
    }

    /// Updates observed hot bytes when a chunk enters `ShufflePartitionStore` and opens the
    /// dual-watermark gate if `reserved_bytes >= high_watermark`.
    pub fn observe_hot_admit(&self, chunk_bytes: usize, pool_reserved_bytes: usize) -> bool {
        let mut st = self.state.lock();
        let opened = st.core.admit_hot_runtime(chunk_bytes, pool_reserved_bytes);
        if opened {
            self.metrics
                .gate_opens_total
                .fetch_add(1, Ordering::Relaxed);
        }
        self.metrics
            .mem_bytes
            .fetch_add(chunk_bytes, Ordering::Relaxed);
        opened
    }

    /// Releases hot bytes when a chunk is reclaimed or dropped without going through drain.
    pub fn observe_hot_release(&self, chunk_bytes: usize, pool_reserved_bytes: usize) {
        let mut st = self.state.lock();
        st.core
            .release_hot_runtime(chunk_bytes, pool_reserved_bytes);
        sub_saturating_usize(&self.metrics.mem_bytes, chunk_bytes);
        self.cv.notify_all();
    }

    /// Attempts to acquire a bounded local-disk or S3 write slot for draining `block_bytes`,
    /// returning an RAII [`DrainSlotGuard`] on admission or `None` under backpressure.
    #[expect(
        clippy::too_many_arguments,
        reason = "Drain slot admission depends on independent topology, disk, pool, and forcing inputs"
    )]
    pub fn try_acquire_drain_slot(
        self: &Arc<Self>,
        pool: &Arc<crate::MemoryPool>,
        block_bytes: usize,
        has_local_spill: bool,
        disk_over_80pct: bool,
        has_s3: bool,
        from_hot: bool,
        force_drain: bool,
    ) -> Option<DrainSlotGuard> {
        let now = GlobalContext::current().monotonic_ns();
        let mut st = self.state.lock();
        if !st.core.local_disk_healthy
            && st
                .local_disk_unhealthy_since_ns
                .is_some_and(|since| now.saturating_sub(since) >= LOCAL_DISK_RECOVERY_COOLDOWN_NS)
        {
            st.core.local_disk_healthy = true;
            st.local_disk_unhealthy_since_ns = None;
        }
        let route = st.core.acquire_drain_slot_runtime(
            block_bytes,
            has_local_spill,
            disk_over_80pct,
            has_s3,
            from_hot,
            force_drain,
        );
        match route {
            DrainRoute::Local => {
                if !from_hot {
                    self.metrics
                        .mem_bytes
                        .fetch_add(block_bytes, Ordering::Relaxed);
                }
                self.metrics
                    .inflight_local_slots
                    .fetch_add(1, Ordering::Relaxed);
                Some(DrainSlotGuard {
                    reservoir: Arc::clone(self),
                    pool: Arc::clone(pool),
                    route: DrainRoute::Local,
                    block_bytes,
                    settled: false,
                })
            }
            DrainRoute::S3 => {
                if !from_hot {
                    self.metrics
                        .mem_bytes
                        .fetch_add(block_bytes, Ordering::Relaxed);
                }
                self.metrics
                    .inflight_s3_slots
                    .fetch_add(1, Ordering::Relaxed);
                Some(DrainSlotGuard {
                    reservoir: Arc::clone(self),
                    pool: Arc::clone(pool),
                    route: DrainRoute::S3,
                    block_bytes,
                    settled: false,
                })
            }
            DrainRoute::Backpressure => None,
        }
    }

    /// Marks local disk unhealthy (e.g. after `ENOSPC`) so subsequent drains route straight to S3
    /// until the cooldown window elapses.
    pub fn mark_local_disk_failed(&self) {
        let now = GlobalContext::current().monotonic_ns();
        let mut st = self.state.lock();
        st.core.local_disk_healthy = false;
        st.local_disk_unhealthy_since_ns = Some(now);
        self.cv.notify_all();
    }

    fn finish_slot(
        &self,
        route: DrainRoute,
        block_bytes: usize,
        outcome: SlotOutcome,
        pool_reserved_bytes: usize,
    ) {
        let now = matches!(outcome, SlotOutcome::LocalDiskError)
            .then(|| GlobalContext::current().monotonic_ns());
        let mut st = self.state.lock();
        st.core
            .release_drain_slot_runtime(route, block_bytes, outcome, pool_reserved_bytes);
        if let Some(ts) = now {
            st.local_disk_unhealthy_since_ns = Some(ts);
        }
        match route {
            DrainRoute::Local => {
                if let SlotOutcome::Ok(spilled_bytes) = outcome {
                    self.metrics
                        .local_spill_bytes_total
                        .fetch_add(spilled_bytes, Ordering::Relaxed);
                }
                sub_saturating_usize(&self.metrics.inflight_local_slots, 1);
            }
            DrainRoute::S3 => {
                if let SlotOutcome::Ok(uploaded_bytes) = outcome {
                    self.metrics
                        .s3_overflow_bytes_total
                        .fetch_add(uploaded_bytes, Ordering::Relaxed);
                    self.metrics
                        .s3_overflow_blocks_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                sub_saturating_usize(&self.metrics.inflight_s3_slots, 1);
            }
            DrainRoute::Backpressure => {}
        }
        sub_saturating_usize(&self.metrics.mem_bytes, block_bytes);
        self.cv.notify_all();
    }

    /// Blocks cooperatively for up to `wait` waiting for any in-flight drain slot or memory
    /// release.
    pub fn wait_for_slot_or_space(&self, wait: Duration) {
        self.metrics
            .backpressure_waits_total
            .fetch_add(1, Ordering::Relaxed);
        let mut guard = self.state.lock();
        self.cv.wait_for(&mut guard, wait);
    }

    /// Wakes all producers waiting on slot or memory backpressure.
    pub fn notify_all(&self) {
        let _guard = self.state.lock();
        self.cv.notify_all();
    }
}

fn sub_saturating_usize(atom: &AtomicUsize, delta: usize) {
    let _ = atom.try_update(Ordering::Relaxed, Ordering::Relaxed, |cur| {
        Some(cur.saturating_sub(delta))
    });
}
