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

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_ir::GlobalContext;
use goose_vector::*;

fn isolated_budget(limit: usize) -> ContainerMemory {
    assert_eq!(limit % 4, 0, "limit must be divisible by 4 for exact 80%");
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(limit / 4 * 5))
        .build();
    let _guard = host.enter();
    ContainerMemory::current().unwrap()
}

#[test]
fn workers_share_one_envelope_with_existing_io_and_restore_it_on_release() {
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(5000))
        .build();
    let _host = host.enter();
    let io = ContainerMemory::current().unwrap();
    let small = ContainerMemory::for_worker(4500).unwrap();
    let large = ContainerMemory::for_worker(10_000).unwrap();
    let same = ContainerMemory::for_worker(5000).unwrap();
    assert_eq!(io.limit(), 4000);
    assert_eq!(large.limit(), 5000);
    small.try_reserve(4500, "stage").unwrap();
    drop(large);
    io.try_reserve(500, "io data").unwrap();
    assert!(same.try_reserve(1, "other stage").is_err());
    io.release(500);
    drop(same);
    assert!(io.try_reserve(1, "other").is_err());
    small.release(4500);
    drop(small);
    assert!(io.try_reserve(4001, "after shutdown").is_err());
}

#[test]
fn spill_workspace_is_physically_isolated_from_saturated_data_pool() {
    let budget = isolated_budget(1 << 20);
    let spill_limit = budget.spill_limit();
    let data_limit = budget.data_limit();
    assert_eq!(spill_limit, (1 << 20) / 16);
    assert_eq!(data_limit + spill_limit, budget.limit());

    // Saturate the operator data pool to 100%.
    budget
        .try_reserve(data_limit, "operators and pages")
        .unwrap();
    assert_eq!(budget.data_active(), data_limit);
    assert!(budget.try_reserve(1, "tmpfs pages").is_err());

    // Spill workspace makes full progress without changing data_active.
    let ws = budget.spill_workspace();
    ws.enable_trace();
    assert_eq!(ws.total_bytes(), spill_limit);
    // Oversize request above dedicated spill capacity fails immediately without touching data pool.
    assert!(ws.acquire_permit(spill_limit + 1, "too large").is_err());
    assert_eq!(budget.data_active(), data_limit);
    let permit = ws.acquire_permit(spill_limit, "codec").unwrap();
    assert_eq!(budget.data_active(), data_limit);
    drop(permit);
    check_trace_quiescent(&ws.take_trace()).unwrap();

    budget.release(data_limit);
    assert_eq!(budget.data_active(), 0);
}

#[test]
fn independent_hosts_and_sibling_databases_have_distinct_ownership() {
    let hosts: Vec<_> = (0..2)
        .map(|_| {
            GlobalContext::isolated()
                .cgroup_memory_limit_bytes(Some(100))
                .build()
        })
        .collect();
    let barrier = std::sync::Barrier::new(2);
    std::thread::scope(|scope| {
        for host in &hosts {
            let barrier = &barrier;
            scope.spawn(move || {
                let left = ContainerMemory::fork_database_host(host);
                let right = ContainerMemory::fork_database_host(host);
                let _left = left.enter();
                let budget = ContainerMemory::current().unwrap();
                budget.try_reserve(80, "first database").unwrap();
                barrier.wait();
                let _right = right.enter();
                assert!(
                    ContainerMemory::current()
                        .unwrap()
                        .try_reserve(1, "sibling database")
                        .is_err()
                );
                budget.release(80);
            });
        }
    });
}

#[test]
fn idle_buffers_have_a_bounded_allowance_separate_from_query_reservations() {
    let budget = isolated_budget(1024);
    let buffer = ContainerMemory::try_retain_buffer(Some(budget.clone()), 32).unwrap();
    assert!(ContainerMemory::try_retain_buffer(Some(budget.clone()), 1).is_none());
    budget.try_reserve(1024, "query").unwrap();
    drop(buffer);
    assert!(ContainerMemory::try_retain_buffer(Some(budget.clone()), 32).is_some());
    budget.release(1024);
}

#[test]
fn concurrent_reservations_share_the_envelope_until_released() {
    let budget = isolated_budget(100);
    let barrier = std::sync::Barrier::new(4);
    let admitted = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                let charge = budget.try_reserve(45, "query");
                if charge.is_ok() {
                    admitted.fetch_add(1, Ordering::Relaxed);
                }
                barrier.wait();
                if charge.is_ok() {
                    budget.release(45);
                }
            });
        }
    });
    assert_eq!(admitted.load(Ordering::Relaxed), 2);
    budget.try_reserve(100, "next query").unwrap();
    budget.release(100);
}

#[cfg(target_os = "linux")]
#[test]
fn non_cgroup_host_memory_enables_container_budget() {
    let host = GlobalContext::isolated()
        .host_file("/proc/meminfo", b"MemTotal:        102400 kB\n")
        .build();
    let _guard = host.enter();
    assert_eq!(host.cgroup_memory_limit_bytes(), None);
    let budget = ContainerMemory::current().expect("non-cgroup host must expose ContainerMemory");
    // 102400 KiB = 100 MiB -> 80% = 80 MiB.
    assert_eq!(budget.limit(), 80 * 1024 * 1024);
    let headroom = (budget.limit() / 16).min(64 << 20) & !4095;
    assert_eq!(budget.spill_limit(), headroom);
    let usable = budget.limit() - headroom;
    budget.try_reserve(usable, "scan").unwrap();
    assert!(budget.try_reserve(1, "overflow").is_err());
    budget.release(usable);

    // Large host (>= 2 GiB) caps dedicated SpillWorkspace at 64 MiB so wide single-row
    // and multi-MiB atomic spill frames fit without borrowing from the data pool.
    let large_host = GlobalContext::isolated()
        .host_file("/proc/meminfo", b"MemTotal:        16777216 kB\n")
        .build();
    let _large_guard = large_host.enter();
    let large_budget = ContainerMemory::current().unwrap();
    assert_eq!(large_budget.spill_limit(), 64 << 20);
    assert_eq!(
        large_budget.data_limit() + large_budget.spill_limit(),
        large_budget.limit()
    );
}

#[test]
fn hermetic_host_without_memory_info_has_no_container_budget() {
    let host = GlobalContext::isolated().build();
    let _guard = host.enter();
    assert!(ContainerMemory::current().is_none());
}
