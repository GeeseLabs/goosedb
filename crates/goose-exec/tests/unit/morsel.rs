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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_exec::test_utils::ext::MorselThreadPoolTestExt;
use goose_exec::test_utils::morsel::*;
use goose_vector::IoWakeSignal;
use goose_vector::MorselIoState;
use parking_lot::Mutex;

fn drain_local(dispatcher: &MorselDispatcher<u32>, drivers: usize) -> Vec<Vec<u32>> {
    (0..drivers)
        .map(|d| {
            let local = dispatcher.take_worker(d);
            std::iter::from_fn(|| local.pop()).collect()
        })
        .collect()
}

#[test]
fn drivers_start_with_balanced_contiguous_runs_and_every_morsel_is_delivered_once() {
    let runs = drain_local(&MorselDispatcher::new(0..10, 4), 4);
    assert_eq!(runs, [vec![0, 1, 2], vec![3, 4, 5], vec![6, 7], vec![8, 9]]);
    let runs = drain_local(&MorselDispatcher::new(0..3, 5), 5);
    assert_eq!(runs, [vec![0], vec![1], vec![2], vec![], vec![]]);
    let runs = drain_local(&MorselDispatcher::new(0..4, 0), 1);
    assert_eq!(runs, [vec![0, 1, 2, 3]]);

    // One driver drains its own run in order, then steals every other run.
    let dispatcher = MorselDispatcher::new(0..103_u32, 8);
    let local = dispatcher.take_worker(0);
    let delivered: Vec<_> = std::iter::from_fn(|| dispatcher.pop(&local, 0)).collect();
    assert_eq!(delivered[..13], (0..13).collect::<Vec<u32>>());
    let mut sorted = delivered;
    sorted.sort_unstable();
    assert_eq!(sorted, (0..103).collect::<Vec<u32>>());
}

#[derive(Default)]
struct TestWakeSignal {
    generation: std::sync::atomic::AtomicU64,
    wakers: Mutex<Vec<Arc<dyn goose_vector::IoSignalWaker>>>,
}

impl TestWakeSignal {
    fn bump(&self) {
        let wakers = {
            let mut guard = self.wakers.lock();
            self.generation.fetch_add(1, Ordering::Release);
            std::mem::take(&mut *guard)
        };
        for w in wakers {
            w.wake();
        }
    }
}

impl IoWakeSignal for TestWakeSignal {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn subscribe(&self, waker: Arc<dyn goose_vector::IoSignalWaker>, observed: u64) -> bool {
        let mut guard = self.wakers.lock();
        if self.generation() != observed {
            return false;
        }
        guard.push(waker);
        true
    }
}

#[test]
fn pop_ready_bypasses_inflight_stragglers_across_drivers_and_returns_wake_ticket() {
    let signal = Arc::new(TestWakeSignal::default());
    let inflight = Mutex::new(std::collections::HashSet::from([0_u32, 1, 3]));
    let dispatcher = MorselDispatcher::new(0..6_u32, 2);
    let w0 = dispatcher.take_worker(0);
    let w1 = dispatcher.take_worker(1);

    let check = |item: &u32| {
        if inflight.lock().contains(item) {
            MorselIoState::Pending(Some((
                Arc::clone(&signal) as Arc<dyn IoWakeSignal>,
                signal.generation(),
            )))
        } else {
            MorselIoState::Ready
        }
    };

    // Driver 0 owns [0, 1, 2]; Driver 1 owns [3, 4, 5].
    // Items 0, 1, 3 are in-flight, so Driver 0 must bypass 0 & 1 to claim 2, then steal 4 & 5
    // from Driver 1 past in-flight item 3.
    let mut ready_first = Vec::new();
    while let ReadyPop::Ready(v) = dispatcher.pop_ready(&w0, 0, check) {
        ready_first.push(v);
    }
    assert_eq!(ready_first, vec![2, 4, 5]);
    assert!(matches!(
        dispatcher.pop_ready(&w0, 0, check),
        ReadyPop::Blocked(Some(_))
    ));
    assert!(matches!(
        dispatcher.pop_ready(&w1, 1, check),
        ReadyPop::Blocked(Some(_))
    ));

    // Item 3 completes first -> Driver 1 steals it from deferred without waiting for 0 or 1.
    inflight.lock().remove(&3);
    signal.bump();
    match dispatcher.pop_ready(&w1, 1, check) {
        ReadyPop::Ready(v) => assert_eq!(v, 3),
        _ => panic!("expected item 3 to become ready"),
    }
    assert!(matches!(
        dispatcher.pop_ready(&w1, 1, check),
        ReadyPop::Blocked(Some(_))
    ));

    // Remaining items 0 & 1 complete -> delivered exactly once, followed by Empty.
    inflight.lock().clear();
    signal.bump();
    let mut tail = Vec::new();
    while let ReadyPop::Ready(v) = dispatcher.pop_ready(&w0, 0, check) {
        tail.push(v);
    }
    tail.sort_unstable();
    assert_eq!(tail, vec![0, 1]);
    assert!(matches!(
        dispatcher.pop_ready(&w0, 0, check),
        ReadyPop::Empty
    ));
    assert!(matches!(
        dispatcher.pop_ready(&w1, 1, check),
        ReadyPop::Empty
    ));
}

#[test]
fn pop_ready_wakes_when_any_distinct_deferred_signal_fires() {
    use std::time::Duration;

    use goose_exec::pool::DriverBlock;
    use goose_exec::pool::MorselThreadPool;
    use goose_exec::pool::QuantumStep;

    let sig_slow = Arc::new(TestWakeSignal::default());
    let sig_fast = Arc::new(TestWakeSignal::default());
    let fast_ready = AtomicBool::new(false);
    let dispatcher = MorselDispatcher::new(0..2_u32, 1);

    let check = |item: &u32| match *item {
        0 => MorselIoState::Pending(Some((
            Arc::clone(&sig_slow) as Arc<dyn IoWakeSignal>,
            sig_slow.generation(),
        ))),
        1 if !fast_ready.load(Ordering::Acquire) => MorselIoState::Pending(Some((
            Arc::clone(&sig_fast) as Arc<dyn IoWakeSignal>,
            sig_fast.generation(),
        ))),
        _ => MorselIoState::Ready,
    };

    let pool = MorselThreadPool::for_worker(1);
    let claimed = Mutex::new(Vec::new());

    std::thread::scope(|s| {
        let sig_slow_bg = Arc::clone(&sig_slow);
        let sig_fast_bg = Arc::clone(&sig_fast);
        let fast_ready_ref = &fast_ready;
        s.spawn(move || {
            // Deterministically wait until MorselThreadPool has actually parked the driver
            // and subscribed PoolIoWaker onto BOTH distinct deferred signals.
            let deadline = fastant::Instant::now() + Duration::from_secs(5);
            while sig_slow_bg.wakers.lock().is_empty() || sig_fast_bg.wakers.lock().is_empty() {
                assert!(
                    fastant::Instant::now() < deadline,
                    "pool did not subscribe to both distinct deferred signals"
                );
                std::thread::yield_now();
            }
            assert_eq!(sig_slow_bg.wakers.lock().len(), 1);
            assert_eq!(sig_fast_bg.wakers.lock().len(), 1);

            // Fire ONLY the second deferred signal (`sig_fast`) while `sig_slow` stays
            // untouched.
            fast_ready_ref.store(true, Ordering::Release);
            sig_fast_bg.bump();
        });

        pool.scope_quanta(
            1,
            &|d| dispatcher.take_worker(d),
            &|d, local, _| match dispatcher.pop_ready(&local, d, check) {
                ReadyPop::Ready(v) => {
                    claimed.lock().push(v);
                    QuantumStep::Done
                }
                ReadyPop::Blocked(ticket) => {
                    QuantumStep::Blocked(local, DriverBlock::scan_io(ticket))
                }
                ReadyPop::Empty => QuantumStep::Done,
            },
        );
        assert_eq!(*claimed.lock(), vec![1]);
        assert_eq!(sig_slow.generation(), 0);
        assert_eq!(sig_fast.generation(), 1);
    });
}
