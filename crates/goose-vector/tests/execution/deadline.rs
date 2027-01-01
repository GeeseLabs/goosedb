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
use std::time::Duration;
use std::time::UNIX_EPOCH;

use goose_ir::GlobalContext;
use goose_ir::runtime::SimRuntime;
use goose_vector::*;

const HOUR_MS: u64 = 3_600_000;

#[test]
fn deadlines_follow_virtual_time_across_a_day_and_restore_on_exit() {
    let runtime = SimRuntime::from_seed(3);
    let context = GlobalContext::isolated()
        .fixed_time(UNIX_EPOCH + Duration::from_secs(1_000))
        .simulation(runtime.clone())
        .build();
    let _entered = context.enter();
    assert_eq!(QueryDeadline::current(), QueryDeadline::default());
    let day = QueryDeadline::after_ms_for_host(&context, Some(24 * HOUR_MS));
    let hour = QueryDeadline::after_ms_for_host(&context, Some(HOUR_MS));
    {
        let _day = day.enter_for_host(Arc::clone(&context));
        assert_eq!(QueryDeadline::current(), day);
        {
            // A nested deadline keeps the earlier of the two.
            let _hour = hour.enter();
            assert_eq!(QueryDeadline::current(), hour);
            let _later = QueryDeadline::after_ms(Some(2 * HOUR_MS)).enter();
            assert_eq!(QueryDeadline::current(), hour);
            runtime.advance_by(HOUR_MS * 1_000_000);
            assert_eq!(QueryDeadline::current().remaining_ms(), Some(0));
            {
                // Cleanup replaces the expired deadline and restores it afterward.
                let _cleanup = QueryDeadline::default().replace();
                assert_eq!(QueryDeadline::current().remaining_ms(), None);
            }
            assert_eq!(QueryDeadline::current(), hour);
        }
        assert_eq!(QueryDeadline::current(), day);
        assert_eq!(day.remaining_ms(), Some(23 * HOUR_MS));
        assert_eq!(
            day.cap(Duration::from_secs(1)),
            Duration::from_secs(1),
            "a short wait is not shortened"
        );
        runtime.advance_by(23 * HOUR_MS * 1_000_000);
        assert_eq!(day.remaining_ms(), Some(0));
        assert_eq!(day.cap(Duration::from_secs(1)), Duration::ZERO);
    }
    assert_eq!(QueryDeadline::current(), QueryDeadline::default());
    // The wall clock moved with virtual time from its fixed start.
    assert_eq!(
        context.now_unix_millis(),
        1_000_000 + i64::try_from(24 * HOUR_MS).unwrap()
    );
}

#[test]
fn deadlines_expire_under_a_fixed_wall_clock() {
    let clock = Arc::new(goose_ir::runtime::SimClock::new(0));
    let context = GlobalContext::isolated()
        .unix_micros(0)
        .monotonic_clock(clock.clone())
        .build();
    let deadline = QueryDeadline::after_ms_for_host(&context, Some(50));
    clock.advance_by(20_000_000);
    assert_eq!(deadline.remaining_ms_for_host(&context), Some(30));
    clock.advance_by(40_000_000);
    assert_eq!(deadline.remaining_ms_for_host(&context), Some(0));
    assert_eq!(context.now_unix_micros(), 0);
}

#[test]
fn the_earliest_deadline_wins_in_either_order() {
    let clock = Arc::new(goose_ir::runtime::SimClock::new(0));
    let context = GlobalContext::isolated()
        .monotonic_clock(clock.clone())
        .build();
    let near = QueryDeadline::after_ms_for_host(&context, Some(5));
    let far = QueryDeadline::after_ms_for_host(&context, Some(50));
    let none = QueryDeadline::default();
    assert_eq!(near.earliest(far), near);
    assert_eq!(far.earliest(near), near);
    assert_eq!(none.earliest(far), far);
    assert_eq!(far.earliest(none), far);
    assert_eq!(none.earliest(none), none);
    {
        let _outer = near.enter_for_host(Arc::clone(&context));
        // A looser deadline never extends the one already active.
        let _inner = far.enter();
        assert_eq!(QueryDeadline::current(), near);
    }
    assert_eq!(QueryDeadline::current(), none);
}

#[test]
fn deadlines_keep_nanosecond_precision_and_saturate_in_one_unit() {
    let clock = Arc::new(goose_ir::runtime::SimClock::new(1_500_000));
    let context = GlobalContext::isolated()
        .monotonic_clock(clock.clone())
        .build();
    let deadline = QueryDeadline::after_ms_for_host(&context, Some(2));
    assert_eq!(deadline.remaining_ns_for_host(&context), Some(2_000_000));
    clock.advance_by(1_999_999);
    // One nanosecond left is not expired.
    assert_eq!(deadline.remaining_ns_for_host(&context), Some(1));
    assert_eq!(deadline.remaining_ms_for_host(&context), Some(1));
    assert_eq!(
        deadline.cap_for_host(&context, Duration::from_secs(1)),
        Duration::from_nanos(1)
    );
    clock.advance_by(1);
    assert_eq!(deadline.remaining_ms_for_host(&context), Some(0));

    // Near the end of the clock's range both units saturate together.
    clock.advance_to(u64::MAX - 10);
    let late = QueryDeadline::after_ms_for_host(&context, Some(u64::MAX));
    assert_eq!(late.remaining_ns_for_host(&context), Some(10));
    assert_eq!(late.remaining_ms_for_host(&context), Some(1));
    clock.advance_to(u64::MAX);
    assert_eq!(late.remaining_ms_for_host(&context), Some(0));
}

#[test]
fn explicit_host_deadlines_ignore_ambient_clock_while_sequential_hosts_isolate() {
    let explicit_clock = Arc::new(goose_ir::runtime::SimClock::new(10_000_000));
    let explicit_host = GlobalContext::isolated()
        .monotonic_clock(explicit_clock.clone())
        .build();
    let ambient_clock = Arc::new(goose_ir::runtime::SimClock::new(900_000_000));
    let ambient_host = GlobalContext::isolated()
        .monotonic_clock(ambient_clock)
        .build();
    let _ambient = ambient_host.enter();

    let bound = QueryDeadline::after_ms_for_host(&explicit_host, Some(25));
    {
        let _guard = bound.enter_for_host(Arc::clone(&explicit_host));
        assert_eq!(QueryDeadline::current().remaining_ms(), Some(25));
        explicit_clock.advance_by(25_000_000);
        assert_eq!(QueryDeadline::current().remaining_ms(), Some(0));
    }

    // Sequential explicit-host scopes bind each simulation's clock cleanly without cross-talk.
    let sim1 = SimRuntime::from_seed(1);
    let ctx1 = GlobalContext::isolated().simulation(sim1.clone()).build();
    sim1.advance_to(5_000_000);
    let _d1 = QueryDeadline::after_ms_for_host(&ctx1, Some(10)).enter_for_host(Arc::clone(&ctx1));

    let sim2 = SimRuntime::from_seed(2);
    let ctx2 = GlobalContext::isolated().simulation(sim2.clone()).build();
    sim2.advance_to(250_000);
    let _d2 = QueryDeadline::after_ms_for_host(&ctx2, Some(1)).enter_for_host(Arc::clone(&ctx2));
    assert_eq!(QueryDeadline::current().remaining_ns(), Some(1_000_000));
    let _d3 = QueryDeadline::after_ms_for_host(&ctx2, Some(2)).replace_for_host(Arc::clone(&ctx2));
    assert_eq!(QueryDeadline::current().remaining_ns(), Some(2_000_000));
}
