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

use std::io;
use std::path::Path;
use std::sync::Arc;

use goose_common::runtime::EntropyDomain;
use goose_common::runtime::SimRuntime;
use goose_common::*;

#[test]
fn isolated_host_uses_only_explicit_inputs() {
    let context = GlobalContext::isolated()
        .env("EXAMPLE_KEY", "value")
        .env("REMOVED", "no")
        .unset_env("REMOVED")
        .home_dir("/virtual-home".into())
        .unix_micros(-42)
        .parallelism(0)
        .host_file("/config/rc", b"settings")
        .build();
    assert_eq!(context.env_var("EXAMPLE_KEY").as_deref(), Some("value"));
    assert!(context.env_var("HOME").is_none());
    assert!(context.env_var("REMOVED").is_none());
    assert_eq!(context.home_dir().unwrap(), Path::new("/virtual-home"));
    assert_eq!(context.now_unix_micros(), -42);
    assert_eq!(context.now_unix_millis(), -1);
    assert_eq!(context.available_parallelism(), 1);
    assert_eq!(context.cgroup_memory_limit_bytes(), None);
    assert_eq!(context.open_file_limit(), None);
    assert_eq!(
        context.read_host_to_string("/config/x/../rc").unwrap(),
        "settings"
    );
    assert_eq!(
        context.read_host_file_limited("/config/rc", 3).unwrap(),
        b"set"
    );
    assert_eq!(
        context.read_host_file("/unconfigured").unwrap_err().kind(),
        io::ErrorKind::PermissionDenied
    );
}

#[test]
fn nested_scopes_restore_context_and_extensions_can_initialize_other_types() {
    struct Outer(u64);
    struct Inner(u32);
    impl runtime::Service for Outer {
        const SLOT: runtime::ServiceSlot = |s| &s.io;
    }
    impl runtime::Service for Inner {
        const SLOT: runtime::ServiceSlot = |s| &s.scheduler;
    }
    let ambient = GlobalContext::current();
    let outer = GlobalContext::isolated().build();
    {
        let _entered_outer = outer.enter();
        let inner = GlobalContext::isolated().build();
        {
            let _entered_inner = inner.enter();
            assert!(Arc::ptr_eq(&GlobalContext::current(), &inner));
            assert_eq!(
                inner
                    .extension_or_init(|context| {
                        assert_eq!(context.extension_or_init(|_| Inner(32)).0, 32);
                        Outer(64)
                    })
                    .0,
                64
            );
            inner.set_extension(Arc::new(Outer(2)));
            assert_eq!(inner.extension::<Outer>().unwrap().0, 2);
        }
        assert!(Arc::ptr_eq(&GlobalContext::current(), &outer));
        assert!(outer.extension::<Outer>().is_none());
    }
    assert!(Arc::ptr_eq(&GlobalContext::current(), &ambient));
}

#[test]
fn monotonic_time_advances_under_a_fixed_wall_clock() {
    let fixed = GlobalContext::isolated().unix_micros(7).build();
    let first = fixed.monotonic_ns();
    assert!(first > 0);
    assert!(fixed.monotonic_ns() >= first);
    assert_eq!(fixed.now_unix_micros(), 7);
    let clock = Arc::new(runtime::SimClock::new(5));
    let manual = GlobalContext::isolated()
        .monotonic_clock(clock.clone())
        .build();
    clock.advance_by(10);
    assert_eq!(manual.monotonic_ns(), 15);
    assert_eq!(manual.fork_extensions().monotonic_ns(), 15);
}

#[test]
fn a_simulation_runtime_supplies_time_entropy_and_no_cpu_clock() {
    let context = |seed| {
        GlobalContext::isolated()
            .unix_micros(1_000)
            .simulation(SimRuntime::from_seed(seed))
            .build()
    };
    let sim = context(11);
    let runtime = sim.simulation().unwrap().clone();
    assert_eq!(sim.monotonic_ns(), 0);
    runtime.advance_by(2_000_000);
    assert_eq!(sim.monotonic_ns(), 2_000_000);
    assert_eq!(sim.now_unix_micros(), 3_000);
    assert_eq!(sim.thread_cpu_time_ns(), Some(2_000_000));
    let draws = |context: &GlobalContext| {
        [
            EntropyDomain::Ids,
            EntropyDomain::Ids,
            EntropyDomain::Network,
        ]
        .map(|domain| context.entropy_u64(domain))
    };
    assert_eq!(draws(&context(11)), draws(&context(11)));
    assert_ne!(draws(&context(11)), draws(&context(12)));
    let forked = sim.fork_extensions();
    assert!(Arc::ptr_eq(forked.simulation().unwrap(), &runtime));
    assert!(GlobalContext::isolated().build().simulation().is_none());
}

#[test]
fn a_simulation_is_the_only_monotonic_clock_regardless_of_builder_order() {
    let runtime = SimRuntime::from_seed(1);
    let other = Arc::new(runtime::SimClock::new(1_000_000));
    let before = GlobalContext::isolated()
        .simulation(runtime.clone())
        .monotonic_clock(other.clone())
        .build();
    let after = GlobalContext::isolated()
        .monotonic_clock(other.clone())
        .simulation(runtime.clone())
        .build();
    runtime.advance_by(7);
    other.advance_by(1);
    assert_eq!(before.monotonic_ns(), 7);
    assert_eq!(after.monotonic_ns(), 7);
    // A system-host context forked with a simulation never reads host CPU clocks.
    let host = GlobalContext::builder_from_host()
        .simulation(runtime.clone())
        .build();
    assert_eq!(host.thread_cpu_time_ns(), Some(7));
}

#[test]
fn cgroup_memory_values_ignore_unlimited_and_invalid_inputs() {
    for raw in ["max", "9223372036854771712", "bad", "0"] {
        assert_eq!(parse_cgroup_limit(raw), None);
    }
    assert_eq!(parse_cgroup_limit("1073741824\n"), Some(1 << 30));
}

#[test]
fn open_file_limit_honors_explicit_and_proc_overrides() {
    let explicit = GlobalContext::isolated()
        .open_file_limit(Some(4096))
        .build();
    assert_eq!(explicit.open_file_limit(), Some(4096));

    let zero = GlobalContext::isolated().open_file_limit(Some(0)).build();
    assert_eq!(zero.open_file_limit(), None);

    let from_proc = GlobalContext::isolated()
        .host_file(
            "/proc/self/limits",
            b"Limit                     Soft Limit           Hard Limit           Units\nMax open files            8192                 65536                files\n",
        )
        .build();
    assert_eq!(from_proc.open_file_limit(), Some(8192));

    let unlimited = GlobalContext::isolated()
        .host_file(
            "/proc/self/limits",
            b"Max open files            unlimited            unlimited            files\n",
        )
        .build();
    assert_eq!(unlimited.open_file_limit(), Some(usize::MAX));

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    assert!(
        GlobalContext::builder_from_host()
            .build()
            .open_file_limit()
            .is_some_and(|n| n > 0)
    );
}

#[cfg(target_os = "linux")]
#[test]
fn proc_statm_rss_subtracts_shared_pages_and_handles_edge_cases() {
    // Normal Linux /proc/self/statm: resident (1024) - shared (128) = 896 anonymous pages.
    let normal = GlobalContext::isolated()
        .host_file("/proc/self/statm", b"2048 1024 128 16 0 512 0\n")
        .build();
    let normal_rss = normal
        .process_rss_bytes()
        .expect("normal statm should parse anonymous RSS");
    assert!(normal_rss >= 896 * 4096);
    assert_eq!(normal_rss % 896, 0);
    let page_size = normal_rss / 896;

    // Kernel counter drift where shared > resident must saturate cleanly to 0.
    let saturated = GlobalContext::isolated()
        .host_file("/proc/self/statm", b"2048 100 128 16 0 512 0\n")
        .build();
    assert_eq!(saturated.process_rss_bytes(), Some(0));

    // Missing or malformed third (`shared`) column falls back conservatively to `resident`.
    let missing_shared = GlobalContext::isolated()
        .host_file("/proc/self/statm", b"2048 512\n")
        .build();
    assert_eq!(missing_shared.process_rss_bytes(), Some(512 * page_size));

    let bad_shared = GlobalContext::isolated()
        .host_file("/proc/self/statm", b"2048 512 invalid\n")
        .build();
    assert_eq!(bad_shared.process_rss_bytes(), Some(512 * page_size));

    // Missing or malformed `resident` column returns None.
    for raw in [b"".as_slice(), b"2048\n", b"2048 invalid 128\n"] {
        let malformed = GlobalContext::isolated()
            .host_file("/proc/self/statm", raw)
            .build();
        assert_eq!(malformed.process_rss_bytes(), None);
    }
}

#[test]
fn next_opaque_id_stays_unique_across_independent_simulated_runtimes() {
    let first_host = GlobalContext::isolated()
        .independent_runtime()
        .unix_micros(0)
        .simulation(SimRuntime::from_seed(42))
        .build();
    let second_host = GlobalContext::isolated()
        .independent_runtime()
        .unix_micros(0)
        .simulation(SimRuntime::from_seed(42))
        .build();
    let first = {
        let _guard = first_host.enter();
        GlobalContext::next_opaque_id()
    };
    let second = {
        let _guard = second_host.enter();
        GlobalContext::next_opaque_id()
    };
    assert!(first > 0);
    assert!(second > first);
}
