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
use std::ffi::OsString;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU64;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use crate::global::Clock;
use crate::global::GlobalContext;
use crate::global::HostMode;
use crate::global::SimRuntime;
use crate::global::UNSET_PURGE_NS;
use crate::global::normalized_path;
use crate::global::runtime;

/// Builds a host-backed or isolated global context.
pub struct GlobalContextBuilder(GlobalContext);

impl GlobalContextBuilder {
    pub(in crate::global) fn new(host: HostMode, services: runtime::InstanceServices) -> Self {
        Self(GlobalContext {
            host,
            env: HashMap::new(),
            home: None,
            working_dir: None,
            clock: None,
            monotonic: None,
            simulation: None,
            parallelism: None,
            cgroup_limit: None,
            open_file_limit: None,
            process_rss_probe: None,
            allocator_purge: None,
            last_allocator_purge_ns: Arc::new(AtomicU64::new(UNSET_PURGE_NS)),
            files: HashMap::new(),
            cached_parallelism: OnceLock::new(),
            cached_cgroup_limit: OnceLock::new(),
            cached_memory_capacity: OnceLock::new(),
            services,
        })
    }

    /// Own the runtime pools instead of inheriting them from the enclosing host.
    pub fn independent_runtime(mut self) -> Self {
        self.0.services = runtime::InstanceServices::default();
        self
    }

    pub fn env(mut self, key: impl Into<OsString>, value: impl Into<OsString>) -> Self {
        self.0.env.insert(key.into(), Some(value.into()));
        self
    }

    pub fn unset_env(mut self, key: impl Into<OsString>) -> Self {
        self.0.env.insert(key.into(), None);
        self
    }

    pub fn home_dir(mut self, home: PathBuf) -> Self {
        self.0.home = Some(home);
        self
    }

    /// Sets the absolute base for relative data paths, including in forked sessions.
    pub fn working_dir(mut self, path: PathBuf) -> Self {
        self.0.working_dir = Some(path);
        self
    }

    pub fn fixed_time(mut self, clock: SystemTime) -> Self {
        self.0.clock = Some(clock);
        self
    }

    pub fn unix_micros(self, micros: i64) -> Self {
        let offset = Duration::from_micros(micros.unsigned_abs());
        self.fixed_time(if micros < 0 {
            UNIX_EPOCH - offset
        } else {
            UNIX_EPOCH + offset
        })
    }

    /// Replaces the monotonic clock used for deadlines and timeouts. A simulation
    /// runtime, if one is installed, takes precedence regardless of call order.
    pub fn monotonic_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.0.monotonic = Some(clock);
        self
    }

    /// Runs every component that reads this context under `runtime`: virtual time,
    /// seeded entropy and hashing, and the cooperative single-thread scheduler.
    pub fn simulation(mut self, runtime: Arc<SimRuntime>) -> Self {
        self.0.simulation = Some(runtime);
        self
    }

    pub fn parallelism(mut self, parallelism: usize) -> Self {
        self.0.parallelism = Some(parallelism);
        self
    }

    pub fn cgroup_memory_limit_bytes(mut self, limit: Option<usize>) -> Self {
        self.0.cgroup_limit = Some(limit);
        self
    }

    pub fn open_file_limit(mut self, limit: Option<usize>) -> Self {
        self.0.open_file_limit = Some(limit.filter(|&v| v > 0));
        self
    }

    pub fn process_rss_probe(
        mut self,
        probe: Arc<dyn Fn() -> Option<usize> + Send + Sync>,
    ) -> Self {
        self.0.process_rss_probe = Some(probe);
        self
    }

    pub fn allocator_purge_hook(mut self, hook: Arc<dyn Fn() + Send + Sync>) -> Self {
        self.0.allocator_purge = Some(hook);
        self
    }

    pub fn host_file(mut self, path: impl AsRef<Path>, bytes: impl Into<Vec<u8>>) -> Self {
        self.0
            .files
            .insert(normalized_path(path.as_ref()), bytes.into());
        self
    }

    pub fn build(self) -> Arc<GlobalContext> {
        self.0
            .services
            .runtime
            .limits
            .get_or_init(|| runtime::RuntimeLimits {
                cores: self.0.available_parallelism(),
                memory: self.0.memory_capacity_bytes(),
                open_files: self.0.open_file_limit(),
            });
        Arc::new(self.0)
    }
}
