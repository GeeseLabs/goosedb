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

use goose_vector::*;

#[test]
fn cumulative_worker_cpu_requires_all_allocated_workers() {
    let query = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    query.set_cpu_workers(&["worker-a".into(), "worker-b".into()]);
    assert_eq!(query.observed_query_cpu(), None);
    query.observe_worker_cpu("worker-a", Some((20, 4)));
    assert_eq!(query.query_cpu(), None);
    assert_eq!(query.observed_query_cpu(), Some((20, 4)));
    query.observe_worker_cpu("worker-b", Some((7, 2)));
    query.observe_worker_cpu("worker-a", Some((10, 4)));
    assert_eq!(query.query_cpu(), Some((27, 6)));
    assert_eq!(query.observed_query_cpu(), Some((27, 6)));
    query.observe_worker_cpu("worker-a", None);
    assert_eq!(query.query_cpu(), None);
    assert_eq!(query.observed_query_cpu(), Some((27, 6)));
    query.observe_worker_cpu("worker-a", Some((15, 4)));
    query.observe_worker_cpu("worker-b", Some((30, 2)));
    assert_eq!(query.query_cpu(), Some((50, 6)));
    assert_eq!(query.observed_query_cpu(), Some((50, 6)));
}

#[cfg(any(
    target_os = "macos",
    all(target_os = "linux", target_pointer_width = "64")
))]
#[test]
fn executor_scopes_retire_cpu_and_stay_isolated_across_queries() {
    let query = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    let other = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    query.set_cpu_capacity(1);
    other.set_cpu_capacity(1);
    let (ready, sample) = std::sync::mpsc::sync_channel(0);
    let (advance, next) = std::sync::mpsc::sync_channel(0);
    std::thread::scope(|scope| {
        let task_query = &query;
        scope.spawn(move || {
            let ctx = goose_ir::GlobalContext::current();
            for _ in 0..3 {
                {
                    let _running = task_query.enter_query_cpu();
                    let start = ctx.thread_cpu_time_ns().unwrap();
                    while ctx.thread_cpu_time_ns().unwrap() - start < 1_000_000 {
                        std::hint::spin_loop();
                    }
                }
                ready.send(()).unwrap();
                next.recv().unwrap();
            }
        });
        let mut prior = 0;
        for _ in 0..3 {
            sample.recv().unwrap();
            let (now, capacity) = query.query_cpu().unwrap();
            assert!(now > prior);
            assert_eq!(capacity, 1);
            assert_eq!(other.query_cpu(), Some((0, 1)));
            prior = now;
            advance.send(()).unwrap();
        }
    });
}

#[cfg(any(
    target_os = "macos",
    all(target_os = "linux", target_pointer_width = "64")
))]
#[test]
fn per_thread_cpu_snapshots_track_active_op_and_reconcile_with_query_total() {
    let query = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    query.set_cpu_capacity(2);
    let (ready, sample) = std::sync::mpsc::sync_channel(0);
    let (advance, next) = std::sync::mpsc::sync_channel(0);
    std::thread::scope(|scope| {
        let task_query = &query;
        std::thread::Builder::new()
            .name("goose-worker-0".into())
            .spawn_scoped(scope, move || {
                let _running = task_query.enter_query_cpu();
                let _op = enter_thread_flow_op(13); // 0-based node idx 12 ("n12")
                let ctx = goose_ir::GlobalContext::current();
                let start = ctx.thread_cpu_time_ns().unwrap();
                while ctx.thread_cpu_time_ns().unwrap() - start < 2_000_000 {
                    std::hint::spin_loop();
                }
                ready.send(()).unwrap();
                next.recv().unwrap();
            })
            .unwrap();

        sample.recv().unwrap();
        let threads = query.query_thread_cpus().unwrap();
        let (_, cap) = query.query_cpu().unwrap();
        assert_eq!(cap, 2);
        let worker = threads.iter().find(|t| t.id == "goose-worker-0").unwrap();
        assert!(worker.active);
        assert_eq!(worker.active_op, Some(12));
        assert_eq!(worker.last_op, Some(12));
        advance.send(()).unwrap();
    });

    let after = query.query_thread_cpus().unwrap();
    let worker = after.iter().find(|t| t.id == "goose-worker-0").unwrap();
    assert!(!worker.active);
    assert_eq!(worker.active_op, None);
    assert!(worker.cpu_ns >= 1_500_000);
    let (total_ns, _) = query.query_cpu().unwrap();
    let sum_ns: u64 = after.iter().map(|t| t.cpu_ns).sum();
    assert_eq!(sum_ns, total_ns);
}
