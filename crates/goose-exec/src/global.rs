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

//! Runtime- and instance-scoped local morsel thread pools for single-node execution.

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicUsize;

use goose_ir::GlobalContext;
use goose_ir::runtime::GlobalService;
use goose_ir::runtime::GlobalServices;
use goose_ir::runtime::RuntimeLimits;
use goose_ir::runtime::Slot;

use crate::pool::MorselThreadPool;

/// Local morsel execution pool shared by instances derived from one runtime.
struct ExecGlobalServices {
    cpus: usize,
    morsel_pool: OnceLock<Arc<MorselThreadPool>>,
}

impl GlobalService for ExecGlobalServices {
    const SLOT: fn(&GlobalServices) -> &Slot = |s| &s.exec;

    fn new(limits: &RuntimeLimits) -> Self {
        Self {
            cpus: limits.cores,
            morsel_pool: OnceLock::new(),
        }
    }
}

impl goose_ir::runtime::Service for ExecGlobalContext {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.exec;
}

impl goose_ir::runtime::Service for crate::engine::result_worker::ResultWorkers {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.result_workers;
}

/// Instance-scoped local morsel pool and local operator counters.
pub struct ExecGlobalContext {
    services: Arc<ExecGlobalServices>,
    morsel_pool: OnceLock<Arc<MorselThreadPool>>,
    /// A configured host pool must never run simulated work.
    simulated_pool: OnceLock<Arc<MorselThreadPool>>,
    pub(crate) active_samplers: AtomicUsize,
    #[cfg(feature = "test-utils")]
    pub(crate) level2_in_memory_joins: AtomicUsize,
}

impl ExecGlobalContext {
    pub fn for_host(host: &GlobalContext) -> Self {
        Self {
            services: host.runtime_service(),
            morsel_pool: OnceLock::new(),
            simulated_pool: OnceLock::new(),
            active_samplers: AtomicUsize::new(0),
            #[cfg(feature = "test-utils")]
            level2_in_memory_joins: AtomicUsize::new(0),
        }
    }

    pub fn of(host: &GlobalContext) -> Arc<Self> {
        host.service_or_init(Self::for_host)
    }

    pub fn current() -> Arc<Self> {
        Self::of(&crate::pool::active_driver_host())
    }

    pub fn with_morsel_threads(threads: usize) -> Self {
        Self::with_morsel_threads_for_host(&crate::pool::active_driver_host(), threads)
    }

    pub fn with_morsel_threads_for_host(host: &GlobalContext, threads: usize) -> Self {
        Self {
            morsel_pool: OnceLock::from(Arc::new(MorselThreadPool::new(threads))),
            ..Self::for_host(host)
        }
    }

    /// Creates an isolated worker-node pool where external caller threads never inline quanta,
    /// so every driver quantum executes strictly on the `threads` pool workers.
    pub fn with_worker_threads_for_host(host: &GlobalContext, threads: usize) -> Self {
        Self {
            morsel_pool: OnceLock::from(Arc::new(MorselThreadPool::for_worker(threads))),
            ..Self::for_host(host)
        }
    }

    pub fn morsel_pool(&self, context: &GlobalContext) -> Arc<MorselThreadPool> {
        if let Some(runtime) = context.simulation() {
            let simulated = || {
                Arc::new(MorselThreadPool::simulated(
                    runtime.clone(),
                    context.available_parallelism(),
                ))
            };
            let pool = self.simulated_pool.get_or_init(simulated);
            // A pool shared with a context under another runtime gets a pool
            // of its own runtime rather than a cached one.
            return if pool.simulates(runtime) {
                pool.clone()
            } else {
                simulated()
            };
        }
        self.morsel_pool
            .get_or_init(|| {
                self.services
                    .morsel_pool
                    .get_or_init(|| Arc::new(MorselThreadPool::new(self.services.cpus)))
                    .clone()
            })
            .clone()
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn has_morsel_pool(&self) -> bool {
        self.morsel_pool.get().is_some()
    }
}

/// Enters an explicit `context` when executing `run` on a different host thread.
pub fn with_host<T>(context: Arc<GlobalContext>, run: impl FnOnce() -> T) -> impl FnOnce() -> T {
    move || {
        let _context = context.enter();
        run()
    }
}

/// Captures the active driver/worker host context before handing a closure to a different host
/// thread.
pub fn with_current<T>(run: impl FnOnce() -> T) -> impl FnOnce() -> T {
    with_host(crate::pool::active_driver_host(), run)
}
