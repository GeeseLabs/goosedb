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

//! Managed local Flock pool supervision and physical resource profile resolution.

mod managed;
pub(crate) mod profile;

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use goose_control::ControlError;
use goose_control::ControlPlane;
use goose_control::ProvisioningPlan;
use goose_control::WorkerProvisioner;
use goose_exec::ExecutionConfig;
use goose_exec::WorkerNode;
use goose_exec::distributed::transport::RpcAuthToken;
use parking_lot::Mutex;

pub(crate) use self::managed::handle_command;
pub(crate) use self::managed::lookup_live;
pub(crate) use self::managed::name_for_endpoint;
use self::profile::NodeLimits;

// The CLI owns all registrations on its private loopback server. Workers use
// the same RPC path as external nodes and leave only after the pool confirms
// they are draining with no active leases or tasks.
pub struct LocalWorkers {
    pub control: ControlPlane,
    pub auth: RpcAuthToken,
    pub limits: NodeLimits,
    pub spill_dir: PathBuf,
    pub workers: Mutex<BTreeMap<String, WorkerNode>>,
}

impl LocalWorkers {
    pub fn apply(&self, plan: &ProvisioningPlan) -> exn::Result<(), ControlError> {
        let mut workers = self.workers.lock();
        for w in &plan.workers {
            if w.releasable
                && workers
                    .get(&w.worker_id)
                    .is_some_and(|n| n.active_tasks() == 0)
            {
                workers.remove(&w.worker_id);
            }
        }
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
        while workers.len() < plan.desired_workers {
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
}

struct LocalProvisioner(Arc<LocalWorkers>);

impl WorkerProvisioner for LocalProvisioner {
    fn name(&self) -> &'static str {
        "local"
    }

    fn poll_interval(&self) -> Option<Duration> {
        Some(Duration::from_secs(1))
    }

    fn reconcile<'a>(
        &'a self,
        plan: &'a ProvisioningPlan,
    ) -> goose_io::BoxFuture<'a, exn::Result<(), ControlError>> {
        let state = self.0.clone();
        let plan = plan.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || state.apply(&plan))
                .await
                .map_err(|err| ControlError::internal(format!("Local worker task failed: {err}")))?
        })
    }
}
