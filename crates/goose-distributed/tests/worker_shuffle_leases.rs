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

use goose_distributed::WorkerNode;
use goose_distributed::protocol::WireMessage;
use goose_distributed::test_utils::WorkerNodeTestExt;
use goose_distributed::transport::send_rpc;
use goose_exec::config::ExecutionConfig;
use goose_io::DiskSpillRuntime;
use goose_ir::GlobalContext;
use goose_ir::runtime::SimClock;
use goose_vector::SpillRuntime;

#[test]
fn cancel_and_idle_expiry_release_sealed_shuffle() {
    for spill in [false, true] {
        let clock = Arc::new(SimClock::new(
            GlobalContext::builder_from_host().build().monotonic_ns(),
        ));
        let host = GlobalContext::builder_from_host()
            .monotonic_clock(clock.clone())
            .build();
        let _scope = host.enter();
        let config = ExecutionConfig {
            shuffle_force_spill: spill,
            ..Default::default()
        };
        let worker = WorkerNode::start_for_host(Arc::clone(&host), "127.0.0.1:0", config).unwrap();
        let inbox = &worker.state().inbox;
        let store = worker.partition_store();
        let dir = tempfile::tempdir().unwrap();
        let disk = Arc::new(DiskSpillRuntime::new(dir.path()));
        for job_id in [1, 2] {
            send_rpc(
                &worker.addr(),
                &WireMessage::OpenJob {
                    job_id,
                    scan_credit: None,
                    profile_shuffle: false,
                    read_limits: Default::default(),
                },
            )
            .unwrap();
            let writer = store
                .begin_attempt(
                    job_id,
                    1,
                    0,
                    1,
                    Some(disk.clone()),
                    inbox.flag(job_id).unwrap(),
                )
                .unwrap();
            writer.append_wire(0, Arc::new(vec![1; 4096])).unwrap();
            writer.seal().unwrap();
        }
        assert!(if spill {
            disk.live_bytes() > 0
        } else {
            store.reserved_bytes() > 0
        });
        send_rpc(&worker.addr(), &WireMessage::CancelJob { job_id: 1 }).unwrap();
        assert!(!store.has_attempt(1, 1));
        let stage = inbox.enter_stage(2, false).unwrap();
        const HOUR_NS: u64 = 3_600_000_000_000;
        clock.advance_by(HOUR_NS);
        inbox.reap_idle();
        assert!(store.has_attempt(2, 1));
        drop(stage);
        inbox.reap_idle();
        assert!(store.has_attempt(2, 1));
        clock.advance_by(HOUR_NS);
        inbox.reap_idle();
        assert!(inbox.flag(2).is_err());
        assert!(!store.has_attempt(2, 1));
        assert_eq!(store.reserved_bytes(), 0);
        assert_eq!(disk.live_bytes(), 0);
    }
}
