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

//! Host-scoped lakehouse runtime state (sink baselines, compaction pins, write layouts,
//! delegation grant cache, custom format registry, shared storage provider, and decoded
//! `.goose` file-view cache) anchored on [`goose_ir::GlobalContext`].

use std::sync::Arc;

use goose_ir::GlobalContext;
use goose_ir::runtime::GlobalService;
use goose_ir::runtime::GlobalServices;
use goose_ir::runtime::RuntimeLimits;
use goose_ir::runtime::Slot;

use crate::FormatRegistry;
use crate::goose_db::GooseFileView;
use crate::storage_provider::IoStorageProvider;

/// Process-scoped lakehouse services shared across database instances derived from one host.
pub(crate) struct LakehouseGlobalServices {
    pub(crate) baselines: crate::sink::lock::Baselines,
    pub(crate) cas_shards: [parking_lot::Mutex<()>; 256],
}

impl GlobalService for LakehouseGlobalServices {
    const SLOT: fn(&GlobalServices) -> &Slot = |s| &s.lakehouse;

    fn new(_limits: &RuntimeLimits) -> Self {
        Self {
            baselines: Default::default(),
            cas_shards: std::array::from_fn(|_| parking_lot::Mutex::new(())),
        }
    }
}

impl goose_ir::runtime::Service for LakehouseGlobalContext {
    const SLOT: goose_ir::runtime::ServiceSlot = |s| &s.lakehouse;
}

/// Per-instance lakehouse caches, format registrations, and publication state.
pub struct LakehouseGlobalContext {
    pub(crate) services: Arc<LakehouseGlobalServices>,
    pub(crate) pins: crate::iceberg::compact::Pins,
    pub(crate) layouts: crate::sink::memory::IcebergWriteLayouts,
    pub(crate) delegation_cache: crate::delegation::GrantCache,
    format_registry: Arc<FormatRegistry>,
    pub(crate) shared_provider: Arc<IoStorageProvider>,
    pub(crate) goose_views: Arc<goose_io::decoded_cache::Cache<Arc<GooseFileView>>>,
}

impl LakehouseGlobalContext {
    pub fn for_host(host: &GlobalContext) -> Self {
        let services: Arc<LakehouseGlobalServices> = host.runtime_service();
        let budget = host
            .memory_capacity_bytes()
            .map_or(64 << 20, |m| (m / 32).min(2 << 30));
        Self {
            services,
            pins: Default::default(),
            layouts: Default::default(),
            delegation_cache: Default::default(),
            format_registry: Arc::default(),
            shared_provider: Arc::new(IoStorageProvider::default()),
            goose_views: goose_io::decoded_cache::Cache::new(
                budget / 4,
                goose_vector::ContainerMemory::current_for_host(host),
            ),
        }
    }

    pub fn of(host: &GlobalContext) -> Arc<Self> {
        host.service_or_init(Self::for_host)
    }

    pub fn format_registry(&self) -> &Arc<FormatRegistry> {
        &self.format_registry
    }
}
