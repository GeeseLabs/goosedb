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

use api::flock::profile::NodeLimits;
use api::flock::*;
use goose_cli::test_utils as api;
use goose_control::ControlPlane;
use goose_exec::distributed::transport::RpcAuthToken;
use goose_io::auth::generate_dev_token;
use parking_lot::Mutex;

#[test]
fn local_workers_register_at_the_requested_width_and_heartbeat() {
    let secret = generate_dev_token().unwrap();
    let control = ControlPlane::new(Default::default())
        .with_job_store(
            Arc::new(goose_control::MemoryJobStore::new(1)),
            goose_control::JobOptions {
                cluster_auth: goose_control::BearerToken::new(secret.clone())
                    .unwrap()
                    .into(),
                ..Default::default()
            },
        )
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let nodes = LocalWorkers {
        control: control.clone(),
        auth: RpcAuthToken::new(secret),
        limits: NodeLimits {
            threads: 1,
            memory_bytes: Some(128 << 20),
        },
        spill_dir: dir.path().join("spill"),
        workers: Mutex::default(),
    };
    nodes.start_fixed(1).unwrap();
    nodes.start_fixed(1).unwrap();
    nodes.heartbeat_all().unwrap();
    let active = control.cluster.healthy_workers();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].cpu_cores, 1);
}
