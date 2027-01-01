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

use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;

use crate::VectorError;
use crate::spill_workspace::SpillWorkspace;
use crate::spill_workspace::core::DEFAULT_SPILL_SLOTS;

/// Cache-line-isolated wrapper eliminating false sharing on hot cross-core atomics.
#[derive(Debug, Default)]
#[repr(align(64))]
pub(crate) struct CachePadded<T>(pub(crate) T);

#[inline]
fn compute_spill_limit(shared_limit: usize) -> usize {
    (shared_limit / 16).min(64 << 20) & !4095
}

#[derive(Debug)]
struct ProcessCharges {
    /// Lock-free atomic counter for operator reservations, cache tiers, and memory-backed
    /// spill pages. Physically isolated from `spill_workspace` and cache-line-aligned.
    data_active: Arc<CachePadded<AtomicUsize>>,
    /// Dedicated FIFO spill workspace holding compact writer buffers and transient codec
    /// scratch permits. Never shares accounting with `data_active`.
    spill_workspace: Arc<SpillWorkspace>,
    idle_buffers: CachePadded<AtomicUsize>,
    worker_limits: Mutex<Vec<usize>>,
    largest_worker: CachePadded<AtomicUsize>,
    query_limits: Mutex<Vec<usize>>,
    smallest_query_limit: CachePadded<AtomicUsize>,
}

impl ProcessCharges {
    fn new(initial_limit: usize, host: &GlobalContext) -> Self {
        let data_active = Arc::new(CachePadded(AtomicUsize::new(0)));
        let spill_limit = compute_spill_limit(initial_limit);
        let spill_workspace = SpillWorkspace::with_data_pool_counter_for_host(
            spill_limit,
            DEFAULT_SPILL_SLOTS,
            Some(Arc::clone(&data_active)),
            host,
        );
        Self {
            data_active,
            spill_workspace,
            idle_buffers: CachePadded(AtomicUsize::new(0)),
            worker_limits: Mutex::new(Vec::new()),
            largest_worker: CachePadded(AtomicUsize::new(0)),
            query_limits: Mutex::new(Vec::new()),
            smallest_query_limit: CachePadded(AtomicUsize::new(usize::MAX)),
        }
    }
}

/// RAII registration of an active bounded query `MemoryPool` cap so idle scan/decoder buffer
/// pools stay proportional to the active query `memory_limit` rather than host RAM.
#[derive(Debug)]
pub struct QueryMemoryLimitGuard {
    limit: usize,
    charged: Arc<ProcessCharges>,
}

impl Drop for QueryMemoryLimitGuard {
    fn drop(&mut self) {
        let mut limits = self
            .charged
            .query_limits
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(idx) = limits.iter().position(|&n| n == self.limit) {
            limits.swap_remove(idx);
        }
        let next = limits.iter().copied().min().unwrap_or(usize::MAX);
        self.charged
            .smallest_query_limit
            .0
            .store(next, Ordering::Release);
    }
}

// Updates happen only at worker startup and shutdown. Reservation hot paths
// read the largest active envelope and charge the lock-free data_active counter.
#[derive(Debug)]
struct WorkerLimit {
    limit: usize,
    charged: Arc<ProcessCharges>,
}

impl Drop for WorkerLimit {
    fn drop(&mut self) {
        let mut limits = self
            .charged
            .worker_limits
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let idx = limits.iter().position(|&n| n == self.limit).unwrap();
        limits.swap_remove(idx);
        self.charged
            .largest_worker
            .0
            .store(limits.iter().copied().max().unwrap_or(0), Ordering::Release);
    }
}

struct ContextBudget(Option<ContainerMemory>);

/// Shared budget split physically into two isolated ledgers:
/// 1. Data pool (`data_limit = shared_limit - spill_limit`): lock-free atomic accounting for
///    operator reservations, managed cache tiers, and memory-backed (`tmpfs`/`ramfs`) spill pages.
/// 2. Dedicated [`SpillWorkspace`] (`spill_limit = (shared_limit / 16).min(64 MiB) & !4095`):
///    FIFO-scheduled workspace for compact spill writer buffers and transient codec permits.
///
/// Automatic sizing uses 80% of usable host or cgroup capacity, leaving 20% headroom for
/// untracked allocations. A larger explicit worker budget opts into a smaller margin while
/// keeping shared accounting.
#[derive(Debug, Clone)]
pub struct ContainerMemory {
    worker: Option<Arc<WorkerLimit>>,
    limit: usize,
    charged: Arc<ProcessCharges>,
}

impl goose_ir::runtime::Service for ContextBudget {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.memory;
}

impl goose_ir::runtime::Service for crate::io_scheduler::HostIoScheduler {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.scheduler;
}

impl ContainerMemory {
    fn for_host(host: &GlobalContext) -> Arc<ContextBudget> {
        if let Some(existing) = host.extension::<ContextBudget>() {
            return existing;
        }
        let build = |ctx: &GlobalContext| {
            let budget = ctx.default_memory_limit_bytes().map(|limit| Self {
                worker: None,
                limit,
                charged: Arc::new(ProcessCharges::new(limit, ctx)),
            });
            ContextBudget(budget)
        };
        if host.shares_host_memory_envelope() {
            host.host_memory_service(build)
        } else {
            host.extension_or_init(build)
        }
    }

    pub fn current_for_host(host: &GlobalContext) -> Option<Self> {
        Self::for_host(host).0.clone()
    }

    /// Register a worker root on `host` for its lifetime. Several workers share the
    /// largest active budget, never the sum. Existing cache and codec handles
    /// see the same aggregate ceiling, while automatic pool sizes stay fixed.
    pub fn for_worker_for_host(host: &GlobalContext, requested: usize) -> Option<Self> {
        let mut budget = Self::for_host(host).0.clone()?;
        let limit = requested.min(host.memory_capacity_bytes()?);
        if limit > budget.limit {
            let charged = &budget.charged;
            let mut limits = charged
                .worker_limits
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            limits.push(limit);
            charged.largest_worker.0.fetch_max(limit, Ordering::Release);
            drop(limits);
            charged
                .spill_workspace
                .sync_total_bytes(compute_spill_limit(budget.shared_limit()));
            budget.worker = Some(Arc::new(WorkerLimit {
                limit,
                charged: charged.clone(),
            }));
        }
        Some(budget)
    }

    /// Forks runtime services for an embedded database while sharing the accounting
    /// envelope of the host that opened it. Independent hosts own independent budgets.
    pub fn fork_database_host(parent: &GlobalContext) -> Arc<GlobalContext> {
        let budget = Self::for_host(parent);
        let child = parent.fork_instance();
        child.set_extension(budget);
        child
    }

    /// Registers an active bounded query memory limit so process-wide idle scan/decode buffer
    /// pools, prefetch windows, and spill tiers scale down to match the tightest active query cap
    /// rather than hoarding a fraction of total host RAM.
    pub fn register_query_limit(&self, limit: usize) -> Option<QueryMemoryLimitGuard> {
        if limit >= self.limit() {
            return None;
        }
        let charged = &self.charged;
        let mut limits = charged
            .query_limits
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        limits.push(limit);
        charged
            .smallest_query_limit
            .0
            .fetch_min(limit, Ordering::Release);
        drop(limits);
        Some(QueryMemoryLimitGuard {
            limit,
            charged: Arc::clone(charged),
        })
    }

    /// Retained scan buffers use a small part of runtime headroom, shared by all
    /// threads and databases on this host. When an explicit query `memory_limit` is active
    /// below the host envelope, retention is bounded proportionally to that query cap so idle
    /// DMA/Parquet buffers never inflate process RSS past the configured limit.
    pub fn try_retain_buffer(budget: Option<Self>, bytes: usize) -> Option<RetainedBuffer> {
        if let Some(host) = &budget {
            let cap = host.effective_limit() / 32;
            let reserve = |used: usize| used.checked_add(bytes).filter(|&sum| sum <= cap);
            host.charged
                .idle_buffers
                .0
                .try_update(Ordering::AcqRel, Ordering::Acquire, reserve)
                .ok()?;
        }
        Some(RetainedBuffer { budget, bytes })
    }

    pub fn limit(&self) -> usize {
        self.worker
            .as_ref()
            .map_or(self.limit, |worker| worker.limit)
    }

    /// Effective memory envelope respecting both this container/worker budget and the
    /// tightest active bounded query `memory_limit` registered on this host.
    pub fn effective_limit(&self) -> usize {
        let active_query_cap = self.charged.smallest_query_limit.0.load(Ordering::Acquire);
        self.limit().min(active_query_cap)
    }

    fn shared_limit(&self) -> usize {
        self.limit
            .max(self.charged.largest_worker.0.load(Ordering::Acquire))
    }

    fn effective_shared_limit(&self) -> usize {
        let active_query_cap = self.charged.smallest_query_limit.0.load(Ordering::Acquire);
        self.shared_limit().min(active_query_cap)
    }

    /// Dedicated spill workspace ceiling (`(effective_shared_limit / 16).min(64 MiB) & !4095`).
    pub fn spill_limit(&self) -> usize {
        compute_spill_limit(self.effective_shared_limit())
    }

    /// Data pool ceiling (`shared_limit - host_spill_limit`), physically isolated from spill
    /// workspace.
    pub fn data_limit(&self) -> usize {
        self.shared_limit() - compute_spill_limit(self.shared_limit())
    }

    /// Current active bytes charged to the lock-free operator data pool.
    pub fn data_active(&self) -> usize {
        self.charged.data_active.0.load(Ordering::Acquire)
    }

    /// Returns the dedicated FIFO [`SpillWorkspace`] paired with this container envelope.
    pub fn spill_workspace(&self) -> Arc<SpillWorkspace> {
        Arc::clone(&self.charged.spill_workspace)
    }

    /// Lock-free atomic reservation against the operator data pool (`data_active <= data_limit`).
    /// Physically isolated from [`SpillWorkspace`] so saturated operators can never starve spill
    /// encoders and spill codecs can never draw from the data pool.
    pub fn try_reserve(&self, bytes: usize, owner: &str) -> exn::Result<(), VectorError> {
        if bytes == 0 {
            return Ok(());
        }
        let limit = self.data_limit();
        let reserve = |used: usize| used.checked_add(bytes).filter(|&next| next <= limit);
        if let Err(used) =
            self.charged
                .data_active
                .0
                .try_update(Ordering::AcqRel, Ordering::Acquire, reserve)
        {
            exn::bail!(VectorError::new(
                ErrorCode::MemoryLimitExceeded,
                format!(
                    "{owner} requested {bytes} bytes with {used} bytes charged to the shared container data memory budget of {limit} bytes"
                )
            ));
        }
        Ok(())
    }

    /// Lock-free atomic release from the operator data pool.
    pub fn release(&self, bytes: usize) {
        let previous = self
            .charged
            .data_active
            .0
            .fetch_sub(bytes, Ordering::AcqRel);
        debug_assert!(previous >= bytes);
    }
}

/// Releases a cached buffer's share of the host's retention allowance on reuse or drop.
pub struct RetainedBuffer {
    budget: Option<ContainerMemory>,
    bytes: usize,
}

impl Drop for RetainedBuffer {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget
                .charged
                .idle_buffers
                .0
                .fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}
