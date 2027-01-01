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

use goose_vector::flush_active_query_cpu;
use goose_vector::maybe_flush_active_query_cpu;

#[test]
fn flushing_without_active_scope_is_a_noop() {
    flush_active_query_cpu();
    maybe_flush_active_query_cpu();
}

#[cfg(any(
    target_os = "macos",
    all(target_os = "linux", target_pointer_width = "64")
))]
mod native_cpu {
    use goose_vector::ScanByteBudget;
    use goose_vector::flush_active_query_cpu;
    use goose_vector::maybe_flush_active_query_cpu;

    fn burn_thread_cpu_ns(target_ns: u64) {
        let ctx = goose_ir::GlobalContext::current();
        let start = ctx.thread_cpu_time_ns().unwrap();
        while ctx.thread_cpu_time_ns().unwrap().saturating_sub(start) < target_ns {
            std::hint::spin_loop();
        }
    }

    #[test]
    fn explicit_flush_publishes_live_cpu_while_scope_stays_open() {
        let query = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
        let other = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
        query.set_cpu_capacity(2);
        other.set_cpu_capacity(2);
        let (ready, sample) = std::sync::mpsc::sync_channel(0);
        let (advance, next) = std::sync::mpsc::sync_channel(0);

        std::thread::scope(|scope| {
            let task_query = &query;
            std::thread::Builder::new()
                .name("goose-flush-explicit".into())
                .spawn_scoped(scope, move || {
                    let _running = task_query.enter_query_cpu();
                    for _ in 0..2 {
                        burn_thread_cpu_ns(2_000_000);
                        flush_active_query_cpu();
                        ready.send(()).unwrap();
                        next.recv().unwrap();
                    }
                    burn_thread_cpu_ns(1_000_000);
                })
                .unwrap();

            let mut prior = 0;
            for _ in 0..2 {
                sample.recv().unwrap();
                let (now, cap) = query.query_cpu().unwrap();
                assert_eq!(cap, 2);
                assert!(
                    now > prior,
                    "expected live CPU to advance: {now} vs {prior}"
                );
                assert_eq!(other.query_cpu(), Some((0, 2)));
                let threads = query.query_thread_cpus().unwrap();
                let worker = threads
                    .iter()
                    .find(|t| t.id == "goose-flush-explicit")
                    .unwrap();
                assert!(worker.active);
                assert_eq!(worker.cpu_ns, now);
                prior = now;
                advance.send(()).unwrap();
            }
        });

        let (final_ns, _) = query.query_cpu().unwrap();
        let threads = query.query_thread_cpus().unwrap();
        let worker = threads
            .iter()
            .find(|t| t.id == "goose-flush-explicit")
            .unwrap();
        assert!(!worker.active);
        assert_eq!(worker.cpu_ns, final_ns);
        assert!(final_ns >= 5_000_000);
    }

    #[test]
    fn periodic_flush_publishes_live_cpu_during_long_running_loop() {
        let query = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
        query.set_cpu_capacity(2);
        let (ready, sample) = std::sync::mpsc::sync_channel(0);
        let (advance, next) = std::sync::mpsc::sync_channel(0);

        std::thread::scope(|scope| {
            let task_query = &query;
            std::thread::Builder::new()
                .name("goose-flush-periodic".into())
                .spawn_scoped(scope, move || {
                    let _running = task_query.enter_query_cpu();
                    let ctx = goose_ir::GlobalContext::current();
                    let start = ctx.thread_cpu_time_ns().unwrap();
                    while ctx.thread_cpu_time_ns().unwrap().saturating_sub(start) < 25_000_000 {
                        for _ in 0..1024 {
                            std::hint::spin_loop();
                        }
                        maybe_flush_active_query_cpu();
                    }
                    ready.send(()).unwrap();
                    next.recv().unwrap();
                })
                .unwrap();

            sample.recv().unwrap();
            let (live_ns, cap) = query.query_cpu().unwrap();
            assert_eq!(cap, 2);
            assert!(
                live_ns >= 10_000_000,
                "expected periodic flush to publish >=10ms CPU while active, got {live_ns}ns"
            );
            let threads = query.query_thread_cpus().unwrap();
            let worker = threads
                .iter()
                .find(|t| t.id == "goose-flush-periodic")
                .unwrap();
            assert!(worker.active);
            assert_eq!(worker.cpu_ns, live_ns);
            advance.send(()).unwrap();
        });

        let (final_ns, _) = query.query_cpu().unwrap();
        let threads = query.query_thread_cpus().unwrap();
        let sum_ns: u64 = threads.iter().map(|t| t.cpu_ns).sum();
        assert_eq!(sum_ns, final_ns);
        assert!(final_ns >= 25_000_000);
    }
}
