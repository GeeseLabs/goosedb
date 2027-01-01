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

use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_common::GlobalContext;
use goose_common::task_path::*;

#[test]
fn completion_spread_and_exclusive_tail_have_different_boundaries() {
    static NOW: AtomicU64 = AtomicU64::new(0);
    fn clock() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    fn measure(complete: bool) -> Sample {
        NOW.store(0, Ordering::Relaxed);
        let attempt = Attempt::begin_for_host(GlobalContext::current(), clock);
        {
            let scope = Fork::detach(3);
            for (driver, time) in [(2, 20), (0, 30), (1, 50)] {
                if driver == 1 && !complete {
                    break;
                }
                NOW.store(time, Ordering::Relaxed);
                scope.branch().completed(driver);
            }
        }
        attempt.finish()
    }
    let partial = measure(false);
    assert_eq!(partial.driver_tail_ns, 0);
    assert_eq!(partial.skew, None);
    let sample = measure(true);
    assert_eq!(sample.driver_tail_ns, 20);
    assert_eq!(
        sample.skew,
        Some(DriverSkew {
            span_ns: 30,
            last_driver: 1
        })
    );

    NOW.store(0, Ordering::Relaxed);
    let attempt = Attempt::begin_for_host(GlobalContext::current(), clock);
    {
        let outer = Fork::detach(2);
        let branch = outer.branch();
        NOW.store(40, Ordering::Relaxed);
        branch.completed(1);
        branch.run(0, || {
            let inner = Fork::detach(3);
            for (driver, time) in [(2, 60), (0, 70), (1, 90)] {
                NOW.store(time, Ordering::Relaxed);
                inner.branch().completed(driver);
            }
        });
        branch.completed(0);
    }
    let nested = attempt.finish();
    assert_eq!(nested.driver_tail_ns, 20);
    assert_eq!(
        nested.skew,
        Some(DriverSkew {
            span_ns: 50,
            last_driver: 0
        })
    );
}

#[test]
fn nested_waits_and_parallel_quanta_count_only_one_path() {
    static NOW: AtomicU64 = AtomicU64::new(0);
    fn clock() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    fn step(n: u64) {
        NOW.fetch_add(n, Ordering::Relaxed);
    }
    let attempt = Attempt::begin_for_host(GlobalContext::current(), clock);
    let input = wait(Wait::Input);
    step(10);
    {
        let spill = wait(Wait::Spill);
        step(4);
        drop(spill);
        let fork = Fork::detach(2);
        let branch = fork.branch();
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    branch.run(0, || {
                        let _credit = wait(Wait::Credit);
                        step(9);
                    });
                    branch.completed(0);
                })
                .join()
                .unwrap();
            scope
                .spawn(|| {
                    branch.run(1, || {
                        let _credit = wait(Wait::Credit);
                        step(80);
                    });
                    branch.completed(1);
                })
                .join()
                .unwrap();
        });
    }
    step(6);
    drop(input);
    let times = attempt.finish();
    assert_eq!(times.driver_tail_ns, 80);
    assert_eq!(times.skew.unwrap().last_driver, 1);
    assert_eq!(times.phases[1..], [16, 9, 4]);
    assert!(Fork::detach(1).handle().is_none());
}

#[test]
fn rest_breakdown_waits_preserve_enclosing_spill_and_track_worker_wall() {
    static NOW: AtomicU64 = AtomicU64::new(100);
    fn clock() -> u64 {
        NOW.load(Ordering::Relaxed)
    }
    fn step(n: u64) {
        NOW.fetch_add(n, Ordering::Relaxed);
    }
    let attempt = Attempt::begin_for_host(GlobalContext::current(), clock);
    {
        let _setup = wait(Wait::StageSetup);
        step(11);
    }
    {
        let _scan = wait_if_running(Wait::ScanIo);
        step(13);
    }
    {
        // Nested wait_if_running(ScanIo) inside Wait::Spill must stay attributed to Spill.
        let _spill = wait(Wait::Spill);
        step(7);
        let _nested_scan = wait_if_running(Wait::ScanIo);
        step(5);
    }
    {
        let _queue = wait(Wait::PoolQueue);
        step(17);
    }
    {
        let _finish = wait(Wait::ExchangeFinish);
        step(19);
    }
    let sample = attempt.finish();
    assert_eq!(sample.worker_wall_ns, 72);
    assert_eq!(sample.phases[3], 12);
    assert_eq!(sample.breakdown.stage_setup_ns, 11);
    assert_eq!(sample.breakdown.scan_io_ns, 13);
    assert_eq!(sample.breakdown.pool_queue_wait_ns, 17);
    assert_eq!(sample.breakdown.exchange_finish_ns, 19);
}

#[test]
fn operator_waits_follow_nested_scopes_and_do_not_consume_path_samples() {
    static NOW: AtomicU64 = AtomicU64::new(0);
    let attempt = Attempt::begin_for_host(GlobalContext::current(), || NOW.load(Ordering::Relaxed));
    let outer = OperatorTimer::begin(None);
    {
        let _spill = wait(Wait::Spill);
        NOW.fetch_add(9, Ordering::Relaxed);
        let _nested = wait_if_running(Wait::ScanIo);
        NOW.fetch_add(7, Ordering::Relaxed);
        {
            let inner = OperatorTimer::begin(None);
            {
                let _in = wait_if_running(Wait::Input);
                NOW.fetch_add(11, Ordering::Relaxed);
                let _credit = wait(Wait::Credit);
                NOW.fetch_add(13, Ordering::Relaxed);
            }
            let time = inner.finish();
            assert_eq!(time.waits.phases, [0, 11, 13, 0]);
            assert_eq!(time.wall_ns, 24);
        }
        NOW.fetch_add(3, Ordering::Relaxed);
    }
    let time = outer.finish();
    assert_eq!(time.waits.phases, [0, 0, 0, 19]);
    assert_eq!(time.waits.breakdown.scan_io_ns, 0);
    assert_eq!(time.wall_ns, 19);
    // The path's enclosing spill includes the input wait and excludes
    // the explicit credit wait, regardless of the nested operator.
    assert_eq!(attempt.finish().phases, [0, 0, 13, 30]);
}

#[test]
fn operator_totals_follow_all_quanta_while_path_follows_one_driver() {
    static NOW: AtomicU64 = AtomicU64::new(0);
    let attempt = Attempt::begin_for_host(GlobalContext::current(), || NOW.load(Ordering::Relaxed));
    let outer = OperatorTimer::begin(None);
    NOW.fetch_add(2, Ordering::Relaxed);
    {
        let fork = Fork::detach(2);
        for (driver, n) in [(0, 3), (1, 5), (0, 11)] {
            fork.branch().run(driver, || {
                let _credit = wait(Wait::Credit);
                NOW.fetch_add(n, Ordering::Relaxed);
            });
        }
    }
    NOW.fetch_add(7, Ordering::Relaxed);
    let time = outer.finish();
    assert_eq!(time.wall_ns, 28);
    assert_eq!(time.waits.phases, [0, 0, 19, 0]);
    assert_eq!(attempt.finish().phases[2], 14);
}
