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

use super::*;

#[test]
fn admission_accounts_for_memory_independently_of_driver_count() {
    let host = goose_ir::GlobalContext::isolated()
        .parallelism(8)
        .cgroup_memory_limit_bytes(Some(1 << 30))
        .build();
    let _host = host.enter();
    let expected_80 = (1usize << 30) / 100 * 80 + (1usize << 30) % 100 * 80 / 100;
    assert_eq!(worker_capacity(8, Some(256 << 20)), 3);
    assert_eq!(worker_memory_budget(None), Some(expected_80));
    assert_eq!(worker_capacity(8, Some(1 << 30)), 1);
    assert!(worker_capacity(8, None) > 2);
}

#[test]
fn grants_across_connections_charge_running_slots_and_reject_weight_drift() {
    let worker = Arc::new(WorkerSlots::new(2));
    let open = |id: &str, weight| {
        worker.demand(
            TenantTag::new(id, weight).unwrap(),
            (1, 1),
            Arc::new(AtomicBool::new(false)),
            QueryDeadline::default(),
        )
    };
    let first = open("shared", 4).unwrap();
    let second = open("shared", 4).unwrap();
    let a = first.acquire().unwrap();
    let b = second.acquire().unwrap();
    let other = open("other", 1).unwrap();
    let waiting = other.request().unwrap();
    assert!(!waiting.granted());
    assert!(matches!(
        open("shared", 1),
        Err(ExecError {
            code: ErrorCode::CasConflict,
            ..
        })
    ));
    let withdrawn = second.request().unwrap();
    assert!(!withdrawn.granted());
    drop(withdrawn);
    let snapshot = worker.snapshot(0);
    assert_eq!(
        (snapshot.capacity, snapshot.peak, snapshot.conflicts),
        (2, 2, 1)
    );
    drop(a);
    assert!(waiting.granted());
    assert_eq!(worker.state.lock().occupied, 2);
    drop((b, first, second));
    assert!(open("shared", 1).is_ok());
    drop(waiting);
    let state = worker.state.lock();
    assert_eq!(state.occupied, 0);
    assert!(
        state
            .clock
            .snapshot()
            .iter()
            .find(|t| t.tenant_id == "shared")
            .unwrap()
            .total_cost
            > 0
    );
}

#[test]
fn runnable_quanta_of_an_earlier_stage_go_first_within_a_tenant() {
    let slots = Arc::new(WorkerSlots::new(1));
    let open = |job| {
        slots
            .demand(
                TenantTag::default(),
                (job, 1),
                Arc::new(AtomicBool::new(false)),
                QueryDeadline::default(),
            )
            .unwrap()
    };
    let first = open(1);
    let second = open(2);
    let occupied = first.acquire().unwrap();
    let later = second.request().unwrap();
    let next = first.request().unwrap();
    drop(occupied);
    assert!(next.granted());
    assert!(!later.granted());
    drop(next);
    assert!(later.granted());
}

#[test]
fn cancelling_queued_demand_leaves_the_running_attempt_in_its_slot() {
    let worker = Arc::new(WorkerSlots::new(1));
    let cancelled = Arc::new(AtomicBool::new(false));
    let demand = worker
        .demand(
            TenantTag::default(),
            (1, 1),
            cancelled.clone(),
            QueryDeadline::default(),
        )
        .unwrap();
    let first = demand.acquire().unwrap();
    cancelled.store(true, Ordering::Release);
    assert!(matches!(
        demand.acquire(),
        Err(ExecError {
            code: ErrorCode::Cancelled,
            ..
        })
    ));
    assert_eq!(worker.state.lock().occupied, 1);
    drop(first);
    assert_eq!(worker.state.lock().occupied, 0);
}
