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

#[derive(Default, Debug)]
struct ProcessCharges {
    active: AtomicUsize,
    idle_buffers: AtomicUsize,
    worker_limits: Mutex<Vec<usize>>,
    largest_worker: AtomicUsize,
}

// Updates happen only at worker startup and shutdown. Reservation hot paths
// read the largest active envelope and charge the same process counter.
#[derive(Debug)]
struct WorkerLimit {
    limit: usize,
    charged: Arc<ProcessCharges>,
}

impl Drop for WorkerLimit {
    fn drop(&mut self) {
        let mut limits = self.charged.worker_limits.lock().unwrap();
        let idx = limits.iter().position(|&n| n == self.limit).unwrap();
        limits.swap_remove(idx);
        self.charged
            .largest_worker
            .store(limits.iter().copied().max().unwrap_or(0), Ordering::Release);
    }
}

struct ContextBudget(Option<ContainerMemory>);

/// Shared budget for query reservations, managed cache tiers and memory-backed spill.
/// Automatic sizing uses 80% of usable cgroup capacity, leaving 20% headroom for untracked
/// allocations. A larger explicit worker budget opts into a smaller margin while keeping
/// shared accounting.
#[derive(Debug, Clone)]
pub struct ContainerMemory {
    worker: Option<Arc<WorkerLimit>>,
    limit: usize,
    charged: Arc<ProcessCharges>,
}

impl ContainerMemory {
    fn for_host(host: &GlobalContext) -> Arc<ContextBudget> {
        host.extension_or_init(|ctx| {
            let budget = ctx
                .cgroup_memory_limit_bytes()
                .and_then(|_| ctx.default_memory_limit_bytes())
                .map(|limit| Self {
                    worker: None,
                    limit,
                    charged: Arc::default(),
                });
            ContextBudget(budget)
        })
    }

    pub fn current() -> Option<Self> {
        Self::for_host(&GlobalContext::current()).0.clone()
    }

    /// Register a worker root for its lifetime. Several workers share the
    /// largest active budget, never the sum. Existing cache and codec handles
    /// see the same aggregate ceiling, while automatic pool sizes stay fixed.
    pub fn for_worker(requested: usize) -> Option<Self> {
        let host = GlobalContext::current();
        let mut budget = Self::for_host(&host).0.clone()?;
        let limit = requested.min(host.memory_capacity_bytes()?);
        if limit > budget.limit {
            let charged = &budget.charged;
            let mut limits = charged.worker_limits.lock().unwrap();
            limits.push(limit);
            charged.largest_worker.fetch_max(limit, Ordering::Release);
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
        let child = parent.fork_extensions();
        child.set_extension(budget);
        child
    }

    /// Retained scan buffers use a small part of runtime headroom, shared by all
    /// threads and databases on this host. They cannot consume query reservations.
    pub fn try_retain_buffer(budget: Option<Self>, bytes: usize) -> Option<RetainedBuffer> {
        if let Some(host) = &budget {
            let reserve = |used: usize| {
                used.checked_add(bytes)
                    .filter(|&sum| sum <= host.limit / 32)
            };
            host.charged
                .idle_buffers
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

    fn shared_limit(&self) -> usize {
        self.limit
            .max(self.charged.largest_worker.load(Ordering::Acquire))
    }

    pub fn try_reserve(&self, bytes: usize, owner: &str) -> exn::Result<(), VectorError> {
        // Keep enough space for a writer to encode the batch that frees an
        // operator reservation. The physical total still cannot exceed limit.
        let limit = self.shared_limit();
        let reserve = (limit / 16).min(8 << 20) / 4096 * 4096;
        self.try_reserve_to(bytes, limit - reserve, owner)
    }

    /// Spill codec allocations may consume the reserved workspace. They still
    /// use the same atomic byte counter as operators and memory-backed files.
    pub fn try_reserve_spill_workspace(
        &self,
        bytes: usize,
        owner: &str,
    ) -> exn::Result<(), VectorError> {
        self.try_reserve_to(bytes, self.shared_limit(), owner)
    }

    fn try_reserve_to(
        &self,
        bytes: usize,
        limit: usize,
        owner: &str,
    ) -> exn::Result<(), VectorError> {
        if bytes == 0 {
            return Ok(());
        }
        let reserve = |used: usize| used.checked_add(bytes).filter(|&next| next <= limit);
        if let Err(used) =
            self.charged
                .active
                .try_update(Ordering::AcqRel, Ordering::Acquire, reserve)
        {
            exn::bail!(VectorError::new(
                ErrorCode::MemoryLimitExceeded,
                format!(
                    "{owner} requested {bytes} bytes with {used} bytes charged to the shared container memory budget of {} bytes",
                    limit
                )
            ));
        }
        Ok(())
    }

    pub fn release(&self, bytes: usize) {
        let previous = self.charged.active.fetch_sub(bytes, Ordering::AcqRel);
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
                .fetch_sub(self.bytes, Ordering::AcqRel);
        }
    }
}
