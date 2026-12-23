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
use std::sync::OnceLock;

use goose_ir::GlobalContext;
use parking_lot::Mutex;

use crate::distributed::stage_sessions::StageSessions;
use crate::distributed::transport::ConnectionPool;
use crate::metrics::SpeculationCounters;
use crate::pool::MorselThreadPool;

pub(crate) type PullPrefetchTask = Box<dyn FnOnce(bool) + Send>;

/// Execution services attached to a host context. Registries belong to the context;
/// default worker threads and pooled TCP connections can be shared across contexts.
#[derive(Default)]
pub struct ExecGlobalContext {
    morsel_pool: OnceLock<Arc<MorselThreadPool>>,
    /// The cooperative pool for the simulation runtime of the context that owns this
    /// extension. It is separate from `morsel_pool`, so a preconfigured host pool never
    /// runs simulated work.
    simulated_pool: OnceLock<Arc<MorselThreadPool>>,
    rpc_pool: OnceLock<Arc<ConnectionPool>>,
    receive_pool: OnceLock<Arc<crate::MemoryPool>>,
    pull_prefetch_pool: OnceLock<Arc<StageSessions<PullPrefetchTask>>>,
    /// Totals across the queries that this context coordinated.
    speculation: Mutex<SpeculationCounters>,
}

impl ExecGlobalContext {
    pub fn current() -> Arc<Self> {
        GlobalContext::current().extension_or_init(|_| Self::default())
    }

    fn process() -> Arc<Self> {
        GlobalContext::global().extension_or_init(|_| Self::default())
    }

    pub fn with_morsel_threads(threads: usize) -> Self {
        Self {
            morsel_pool: OnceLock::from(Arc::new(MorselThreadPool::new(threads))),
            ..Self::default()
        }
    }

    /// Creates an isolated worker-node pool where external caller threads never inline quanta,
    /// so every driver quantum executes strictly on the `threads` pool workers.
    pub fn with_worker_threads(threads: usize) -> Self {
        Self {
            morsel_pool: OnceLock::from(Arc::new(MorselThreadPool::for_worker(threads))),
            ..Self::default()
        }
    }

    /// Uses a separate TCP connection pool for this context.
    pub fn with_isolated_rpc_pool(mut self) -> Self {
        self.rpc_pool = OnceLock::from(Arc::new(ConnectionPool::default()));
        self
    }

    /// Backup fragment executions of every query coordinated in this context.
    pub fn speculation(&self) -> SpeculationCounters {
        *self.speculation.lock()
    }

    pub(crate) fn record_speculation(&self, record: impl FnOnce(&mut SpeculationCounters)) {
        record(&mut self.speculation.lock());
    }

    pub(crate) fn morsel_pool(&self) -> Arc<MorselThreadPool> {
        if goose_ir::runtime::simulation_installed() {
            let context = GlobalContext::current();
            if let Some(runtime) = context.simulation() {
                let simulated = || {
                    Arc::new(MorselThreadPool::simulated(
                        runtime.clone(),
                        context.available_parallelism(),
                    ))
                };
                let pool = self.simulated_pool.get_or_init(simulated);
                // An extension shared with a context under another runtime gets a pool
                // of its own runtime rather than a cached one.
                return if pool.simulates(runtime) {
                    pool.clone()
                } else {
                    simulated()
                };
            }
        }
        self.morsel_pool
            .get_or_init(|| {
                let process = Self::process();
                if std::ptr::eq(self, process.as_ref()) {
                    Arc::new(MorselThreadPool::new(
                        GlobalContext::global().available_parallelism(),
                    ))
                } else {
                    process.morsel_pool()
                }
            })
            .clone()
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn has_morsel_pool(&self) -> bool {
        self.morsel_pool.get().is_some()
    }

    pub(crate) fn receive_pool(&self) -> Arc<crate::MemoryPool> {
        self.receive_pool
            .get_or_init(|| {
                let min_cap = crate::distributed::transport::MAX_FRAME_BYTES;
                let max_cap = min_cap.saturating_mul(4);
                let cap = GlobalContext::current()
                    .memory_capacity_bytes()
                    .map_or(min_cap, |bytes| (bytes / 8).clamp(min_cap, max_cap));
                crate::MemoryPool::new(cap)
            })
            .clone()
    }

    pub(crate) fn rpc_pool(&self) -> Arc<ConnectionPool> {
        self.rpc_pool
            .get_or_init(|| {
                let process = Self::process();
                if std::ptr::eq(self, process.as_ref()) {
                    Arc::new(ConnectionPool::default())
                } else {
                    process.rpc_pool()
                }
            })
            .clone()
    }

    pub(crate) fn pull_prefetch_pool(&self) -> Arc<StageSessions<PullPrefetchTask>> {
        self.pull_prefetch_pool
            .get_or_init(|| {
                let process = Self::process();
                if std::ptr::eq(self, process.as_ref()) {
                    let cpus = GlobalContext::global().available_parallelism();
                    let warm = cpus.clamp(1, 32);
                    let max_sessions = cpus.saturating_mul(16).clamp(64, 2048);
                    StageSessions::new(max_sessions, warm, |job: PullPrefetchTask| job(true))
                } else {
                    process.pull_prefetch_pool()
                }
            })
            .clone()
    }
}

/// Captures a context before handing a closure to a different host thread.
pub(crate) fn with_current<T>(run: impl FnOnce() -> T) -> impl FnOnce() -> T {
    let context = GlobalContext::current();
    let tenant = goose_ir::TenantTag::current();
    move || {
        let _context = context.enter();
        let _tenant = tenant.enter();
        run()
    }
}
