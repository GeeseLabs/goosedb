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

//! Managed local Flock static worker supervision and physical resource profile resolution.

pub(crate) mod managed;
pub(crate) mod profile;

use std::collections::BTreeMap;
use std::path::PathBuf;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_distributed::WorkerNode;
use goose_distributed::transport::RpcAuthToken;
use goose_exec::ExecutionConfig;
use parking_lot::Mutex;

pub(crate) use self::managed::handle_command;
pub(crate) use self::managed::lookup_live;
pub(crate) use self::managed::lookup_live_admin;
pub(crate) use self::managed::name_for_endpoint;
pub(crate) use self::managed::not_running;
use self::profile::NodeLimits;

/// Owns a fixed set of loopback workers attached to a local Flock coordinator.
pub struct LocalWorkers {
    pub control: ControlPlane,
    pub auth: RpcAuthToken,
    pub limits: NodeLimits,
    pub spill_dir: PathBuf,
    pub workers: Mutex<BTreeMap<String, WorkerNode>>,
}

impl LocalWorkers {
    pub fn start_fixed(&self, count: usize) -> exn::Result<(), ControlError> {
        let mut workers = self.workers.lock();
        while workers.len() < count {
            let id = format!("local-{}", goose_io::new_run_id());
            let config = ExecutionConfig::default()
                .with_num_drivers(self.limits.threads)
                .with_memory_limit_bytes(self.limits.memory_bytes);
            let worker = WorkerNode::start_with_storage_and_token(
                "127.0.0.1:0",
                config,
                goose_io::io_storage_provider_with_spill_dir(Some(self.spill_dir.clone())),
                Some(self.auth.clone()),
            )
            .map_err(ControlError::from_distributed)?;
            self.control
                .register_worker(id.clone(), worker.addr(), None, worker.cpu_cores())?;
            workers.insert(id, worker);
        }
        Ok(())
    }

    pub fn heartbeat_all(&self) -> exn::Result<(), ControlError> {
        let workers = self.workers.lock();
        for (id, worker) in workers.iter() {
            if self
                .control
                .cluster
                .heartbeat(id, worker.active_tasks(), None)
                .is_err()
            {
                self.control.register_worker(
                    id.clone(),
                    worker.addr(),
                    None,
                    worker.cpu_cores(),
                )?;
            }
        }
        Ok(())
    }

    pub(crate) fn stop_all(&self) {
        let workers = std::mem::take(&mut *self.workers.lock());
        for (_, mut worker) in workers {
            worker.stop();
        }
    }
}
