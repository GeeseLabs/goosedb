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

use std::collections::BTreeSet;

use x::policy::allowlists::TEST_WALL_CLOCK_SLEEP_ALLOWLIST;
use x::policy::allowlists::UNMANAGED_ALLOWLIST;
use x::policy::check_source;
use x::policy::source::test_module_paths;
use x::policy::tokens::production_tokens;
use x::policy::tokens::rust_tokens;
use x::policy::unmanaged::Unmanaged;
use x::policy::unmanaged::check_unmanaged_allowlist;
use x::policy::unmanaged::counts_unmanaged;
use x::policy::unmanaged::unmanaged_sites;
use x::policy::unmanaged::wall_clock_sleep_sites;

const LIB: &str = "crates/goose-exec/src/lib.rs";

/// A source with the given numbers of clock, entropy and spawn call sites.
fn reviewed_sites(clock: usize, entropy: usize, spawn: usize) -> String {
    [
        "fn a() { Instant::now(); }".repeat(clock),
        "fn b() { RandomState::new(); }".repeat(entropy),
        "fn c() { thread::scope(|_| {}); }".repeat(spawn),
    ]
    .concat()
}

fn unmanaged_kinds(source: &str) -> Vec<Unmanaged> {
    unmanaged_sites(&production_tokens(source))
        .into_iter()
        .map(|(_, kind)| kind)
        .collect()
}

#[test]
fn rejects_new_unmanaged_clock_entropy_and_spawn_outside_runtime_adapters() {
    let leaks = [
        (
            "fn f() { let _ = fastant::Instant::now(); }",
            "unmanaged clock",
        ),
        (
            "async fn f() { tokio::time::sleep(DELAY).await; }",
            "unmanaged clock",
        ),
        ("fn f() { std::thread::sleep(DELAY); }", "unmanaged clock"),
        (
            "fn f() { let _ = std::hash::RandomState::new(); }",
            "unmanaged entropy",
        ),
        (
            "fn f() { let _ = RandomState::default(); }",
            "unmanaged entropy",
        ),
        ("fn f() { let _ = rand::rng(); }", "unmanaged entropy"),
        (
            "fn f() { std::thread::spawn(|| {}); }",
            "unmanaged thread or task spawn",
        ),
        (
            "fn f() { std::thread::Builder::new(); }",
            "unmanaged thread or task spawn",
        ),
        (
            "fn f() { tokio::spawn(work()); }",
            "unmanaged thread or task spawn",
        ),
        (
            "fn f() { handle.spawn_blocking(work); }",
            "unmanaged thread or task spawn",
        ),
    ];
    for (source, message) in leaks {
        for path in [
            LIB,
            "crates/goose-io/src/new_module.rs",
            "crates/goose-cli/src/main.rs",
            "crates/goose-test-utils/src/dst.rs",
            "crates/goose-test-utils/src/dst/scenario.rs",
            "crates/goose-test-utils/src/main.rs",
        ] {
            let error = check_source(path, source).unwrap_err();
            assert!(error.contains(message), "{path}: {source}: {error}");
            assert!(error.starts_with(&format!("{path}:1: ")), "{error}");
        }
        for path in [
            "crates/goose-common/src/global.rs",
            "crates/goose-common/src/runtime/sim.rs",
            "crates/goose-bench/src/lib.rs",
            "crates/goose-test-utils/src/fixtures.rs",
            "crates/goose-test-utils/src/dst_unrelated.rs",
        ] {
            assert!(check_source(path, source).is_ok(), "{path}: {source}");
        }
        // Tests may use host services, but TEST_WALL_CLOCK_SLEEPS limits their sleeps.
        let in_tests = check_source("crates/goose-exec/tests/a.rs", source);
        assert_eq!(in_tests.is_err(), source.contains("sleep"), "{source}");
        let in_test = format!("#[cfg(test)] mod tests {{ {source} }} #[test] {source}");
        assert!(check_source(LIB, &in_test).is_ok(), "{source}");
    }
    assert!(check_source(LIB, "fn f() { ctx.monotonic_ns(); ctx.entropy_u64(d); }").is_ok());
}

#[test]
fn reviewed_files_keep_existing_unmanaged_sites_but_cannot_add_one() {
    assert!(
        UNMANAGED_ALLOWLIST
            .windows(2)
            .all(|pair| pair[0].0 < pair[1].0),
        "sorted without duplicates"
    );
    let &(path, clock, entropy, spawn) = UNMANAGED_ALLOWLIST
        .iter()
        .find(|(_, clock, entropy, spawn)| *clock > 0 && *entropy > 0 && *spawn > 0)
        .unwrap();
    let existing = reviewed_sites(clock, entropy, spawn);
    assert!(check_source(path, &existing).is_ok());
    for extra in [
        "fn d() { Instant::now(); }",
        "fn d() { RandomState::new(); }",
        "fn d() { thread::scope(|_| {}); }",
    ] {
        assert!(
            check_source(path, &format!("{existing}{extra}")).is_err(),
            "{extra}"
        );
    }
}

#[test]
fn resolves_aliased_grouped_and_glob_imports_of_unmanaged_services() {
    use Unmanaged::Clock;
    use Unmanaged::Entropy;
    use Unmanaged::Spawn;
    for (source, expected) in [
        (
            "use std::thread as th; fn f() { th::spawn(|| {}); }",
            vec![Spawn],
        ),
        (
            "use std::thread::{self as t, spawn}; fn f() { spawn(|| {}); t::sleep(D); }",
            vec![Spawn, Clock],
        ),
        (
            "use std::thread::{self}; fn f() { thread::Builder::new(); }",
            vec![Spawn],
        ),
        (
            "use std::thread::spawn as go; fn f() { go(|| {}); }",
            vec![Spawn],
        ),
        (
            "use std::time::{Instant as Clock}; fn f() { Clock::now(); }",
            vec![Clock],
        ),
        (
            "use std::hash::RandomState as Rs; fn f() { Rs::new(); }",
            vec![Entropy],
        ),
        (
            "use tokio::{spawn as run, time}; async fn f() { run(work()); time::sleep(D).await; }",
            vec![Spawn, Clock],
        ),
        (
            "use ::std::{thread::Builder as B, time::*}; fn f() { B::new(); }",
            vec![Spawn],
        ),
        (
            "use tokio::time::*; async fn f() { timeout(D, work()).await; }",
            vec![Clock],
        ),
        (
            "fn f() { use std::thread::scope as s; s(|_| {}); }",
            vec![Spawn],
        ),
    ] {
        assert_eq!(unmanaged_kinds(source), expected, "{source}");
    }
    let source = "use std::thread::spawn as go;\nfn f() { go(|| {}); }";
    let error = check_source(LIB, source).unwrap_err();
    assert!(
        error.starts_with(&format!("{LIB}:2: unmanaged thread or task spawn")),
        "{error}"
    );
    // An import is not a call site, and an imported name counts only where it is called.
    for source in [
        "use std::thread::{self, spawn}; use std::time::Instant as Clock;",
        "use std::thread::Builder; fn f(builder: Builder) -> Builder { builder }",
        "use std::thread::scope; fn spawn(scope: &Scope) {}",
        "use tokio::time::Instant; struct S { deadline: Instant }",
        "fn f() -> impl Sized + use<> {}",
    ] {
        assert!(unmanaged_kinds(source).is_empty(), "{source}");
        assert!(check_source(LIB, source).is_ok(), "{source}");
    }
}

#[test]
fn resolves_chained_import_aliases() {
    use Unmanaged::Clock;
    use Unmanaged::Spawn;
    for (source, expected) in [
        (
            "use std::thread as a; use a as b; fn f() { b::spawn(|| {}); }",
            vec![Spawn],
        ),
        (
            "use std::thread::spawn as go; use go as run; fn f() { run(|| {}); }",
            vec![Spawn],
        ),
        (
            "use std::time::Instant as A; use A as B; use B as C; fn f() { C::now(); }",
            vec![Clock],
        ),
        (
            "use std::thread as a; use self::a as b; use b::spawn as go; fn f() { go(|| {}); }",
            vec![Spawn],
        ),
        (
            "use self::{a::sleep as nap}; use std::thread as a; fn f() { nap(D); }",
            vec![Clock],
        ),
        (
            "use std::thread as th; fn f() { self::th::spawn(|| {}); }",
            vec![Spawn],
        ),
        (
            "fn f() { use run as go; go(|| {}); } use std::thread::spawn as run;",
            vec![Spawn],
        ),
        (
            "use std::thread as th; use th::*; fn f() { spawn(|| {}); }",
            vec![Spawn],
        ),
        (
            "use std::thread::*; use spawn as go; fn f() { go(|| {}); }",
            vec![Spawn],
        ),
    ] {
        assert_eq!(unmanaged_kinds(source), expected, "{source}");
    }
    for source in [
        "use a as b; use b as a; fn f() { b::spawn(|| {}); a(); b(); }",
        "use a as a; fn f() { a::spawn(|| {}); a(); }",
        "use a as b; use b as c; use c as a; use std::thread::*; fn f() { c(|| {}); }",
        "use a::x as b; use b::y as a; fn f() { a::spawn(|| {}); }",
        "use log::log; use std::thread as log2; fn f() { log(x); log::spawn(x); }",
    ] {
        assert!(unmanaged_kinds(source).is_empty(), "{source}");
        assert!(check_source(LIB, source).is_ok(), "{source}");
    }
}

#[test]
fn counts_turbofish_calls_of_imported_and_full_paths() {
    use Unmanaged::Spawn;
    for (source, expected) in [
        (
            "use std::thread::spawn; fn f() { spawn::<_, ()>(|| ()); }",
            vec![Spawn],
        ),
        (
            "use std::thread::spawn as go; fn f() { go::<F, T>(f); }",
            vec![Spawn],
        ),
        (
            "use std::thread::spawn as go; use go as run; fn f() { run::<F, T>(f); }",
            vec![Spawn],
        ),
        ("fn f() { thread::spawn::<F, T>(f); }", vec![Spawn]),
        (
            "fn f() { std::thread::spawn::<_, Box<dyn Fn() -> Vec<Vec<u8>>>>(f).join(); }",
            vec![Spawn],
        ),
        (
            "use tokio::task::spawn_blocking as block; async fn f() { block::<_, Result<(), E>>(w).await; }",
            vec![Spawn],
        ),
        (
            "use std::thread::scope; fn f() { scope::<_, ()>(|s| { s.spawn(a); }); }",
            vec![Spawn; 2],
        ),
        (
            "fn f() { handle.spawn_blocking::<_, u8>(work); }",
            vec![Spawn],
        ),
        (
            "fn f() { std::thread::Builder::new().spawn::<_, ()>(work)?.join(); }",
            vec![Spawn],
        ),
        (
            "fn f() { std::thread::Builder::new().name::<String>(n).spawn(work); }",
            vec![Spawn],
        ),
    ] {
        assert_eq!(unmanaged_kinds(source), expected, "{source}");
    }
    let source = "use std::thread::spawn;\nfn f() { spawn::<_, ()>(|| ()); }";
    let error = check_source(LIB, source).unwrap_err();
    assert!(
        error.starts_with(&format!("{LIB}:2: unmanaged thread or task spawn")),
        "{error}"
    );
    // A turbofish in a type, a path that continues after its turbofish and a function
    // item that is not called are not call sites.
    for source in [
        "use std::thread::{spawn, Builder}; fn f() { let x: Vec::<u8> = Vec::new(); let b: Builder::<> = make(); }",
        "use std::thread::spawn as go; fn f() { let x = go::<F, T>::OUTPUT; go::<F>::new(); }",
        "use std::thread::scope; fn f(x: Wrapper::<scope>) -> Option::<u8> { None }",
        "use std::thread::spawn; fn f() { let g = spawn::<F, T>; }",
        "use std::thread::spawn; fn f() { let x = spawn::<(u8,) ; }",
        "fn f() { let s = handle.spawn::<u8>; }",
    ] {
        assert!(unmanaged_kinds(source).is_empty(), "{source}");
        assert!(check_source(LIB, source).is_ok(), "{source}");
    }
}

#[test]
fn counts_each_unmanaged_call_path_once() {
    use Unmanaged::Clock;
    use Unmanaged::Entropy;
    use Unmanaged::Spawn;
    for (source, expected) in [
        ("fn f() { tokio::time::Instant::now(); }", vec![Clock]),
        (
            "async fn f() { tokio::time::sleep_until(t).await; }",
            vec![Clock],
        ),
        (
            "fn f() { rand::thread_rng(); getrandom::getrandom(&mut b); }",
            vec![Entropy, Entropy],
        ),
        (
            "fn f() { std::thread::Builder::new().name(n).spawn(work)?.join(); }",
            vec![Spawn],
        ),
        ("fn f() { Handle::current().spawn(work()); }", vec![Spawn]),
        (
            "fn f() { std::thread::scope(|s| { s.spawn(a); s.spawn(b); }); }",
            vec![Spawn; 3],
        ),
    ] {
        assert_eq!(unmanaged_kinds(source), expected, "{source}");
    }
}

#[test]
fn ignores_unmanaged_paths_that_never_run() {
    for source in [
        "const NAME: &str = stringify!(std::thread::spawn);",
        "const NAME: &str = concat!(\"at \", stringify!(Instant::now()));",
        "const DOC: &str = include_str!(\"thread/spawn.md\");",
        "fn f() -> bool { cfg!(feature = \"rand\") }",
        "#[doc = \"tokio::spawn\"] #[instrument(skip(std::thread::spawn))] fn f() {}",
        "#![attribute(rand::rng, Instant::now)]",
        "/// Calls `std::thread::spawn`.\nfn f() {}",
    ] {
        assert!(unmanaged_kinds(source).is_empty(), "{source}");
        assert!(check_source(LIB, source).is_ok(), "{source}");
    }
    for source in [
        "fn f() { log::info!(\"{:?}\", Instant::now()); }",
        "fn f() { let handles = vec![std::thread::spawn(work)]; }",
    ] {
        assert_eq!(unmanaged_kinds(source).len(), 1, "{source}");
    }
}

#[test]
fn inert_macro_bodies_never_register_imports_or_test_scopes() {
    use Unmanaged::Spawn;
    for (source, expected) in [
        // A `use` written as text binds nothing, so `t::spawn` is not `std::thread::spawn`.
        (
            "const S: &str = stringify!(use std::thread as t;); fn f() { t::spawn(w); }",
            vec![],
        ),
        (
            "const S: &str = concat!(stringify!(use std::thread::*;)); fn f() { spawn(w); }",
            vec![],
        ),
        // A test attribute written as text removes none of the code around it.
        (
            "fn f() { stringify!(#![cfg(test)]); std::thread::spawn(w); }",
            vec![Spawn],
        ),
        (
            "stringify! { #[cfg(test)] } fn f() { std::thread::spawn(w); }",
            vec![Spawn],
        ),
        (
            "const S: &str = stringify!(#[test]); fn f() { std::thread::spawn(w); }",
            vec![Spawn],
        ),
    ] {
        assert_eq!(unmanaged_kinds(source), expected, "{source}");
    }
    let hidden = "fn f() { stringify!(#![cfg(test)]); println!(\"no\"); }";
    assert!(check_source(LIB, hidden).is_err(), "{hidden}");
    assert_eq!(
        test_module_paths(
            "crates/goose-io/src/lib.rs",
            "const S: &str = stringify!(#[cfg(test)] mod hidden;); #[cfg(test)] mod tests;",
        ),
        ["crates/goose-io/src/tests.rs", "crates/goose-io/src/tests/"]
    );
}

#[test]
fn counts_spawn_local_method_calls_as_spawns() {
    for source in [
        "fn f(local: &LocalSet) { local.spawn_local(work()); }",
        "fn f() { tokio::task::LocalSet::new().spawn_local(work()); }",
        "fn f(local: &LocalSet) { local.spawn_local::<F>(work()); }",
    ] {
        assert_eq!(unmanaged_kinds(source), [Unmanaged::Spawn], "{source}");
        let error = check_source(LIB, source).unwrap_err();
        assert!(error.contains("unmanaged thread or task spawn"), "{error}");
    }
    assert!(unmanaged_kinds("fn f(s: &S) -> bool { s.spawn_local }").is_empty());
}

#[test]
fn reviewed_counts_are_exact_and_name_counted_sources() {
    let &(path, clock, entropy, spawn) = UNMANAGED_ALLOWLIST
        .iter()
        .find(|(_, clock, entropy, spawn)| *clock > 0 && *entropy > 0 && *spawn > 0)
        .unwrap();
    for lowered in [
        (clock - 1, entropy, spawn),
        (clock, entropy - 1, spawn),
        (clock, entropy, spawn - 1),
    ] {
        let (clock, entropy, spawn) = lowered;
        let error = check_source(path, &reviewed_sites(clock, entropy, spawn)).unwrap_err();
        let fix = format!("lower the entry to (\"{path}\", {clock}, {entropy}, {spawn})");
        assert!(error.starts_with(&format!("{path}: ")), "{error}");
        assert!(error.contains(&fix), "{error}");
    }
    let error = check_source(path, "fn f() {}").unwrap_err();
    assert!(error.ends_with("remove the entry"), "{error}");

    let counted: BTreeSet<_> = UNMANAGED_ALLOWLIST.iter().map(|(path, ..)| *path).collect();
    assert!(check_unmanaged_allowlist(UNMANAGED_ALLOWLIST, &counted).is_ok());
    let stale = [
        (path, clock, entropy, spawn),
        ("crates/goose-io/src/gone.rs", 1, 0, 0),
    ];
    let error = check_unmanaged_allowlist(&stale, &counted).unwrap_err();
    assert!(
        error.starts_with("crates/goose-io/src/gone.rs: "),
        "{error}"
    );
    assert!(error.contains("remove the entry"), "{error}");
    let empty = [(path, 0, 0, 0)];
    assert!(check_unmanaged_allowlist(&empty, &counted).is_err());

    for path in [
        "crates/goose-exec/src/pool.rs",
        "crates/goose-test-utils/src/dst.rs",
        "crates/goose-test-utils/src/dst/runner.rs",
        "crates/goose-test-utils/src/main.rs",
    ] {
        assert!(counts_unmanaged(path, false), "{path}");
        assert!(!counts_unmanaged(path, true), "{path}");
    }
    for path in [
        "crates/goose-common/src/runtime/sim.rs",
        "crates/goose-common/src/global.rs",
        "crates/goose-exec/tests/a.rs",
        "crates/goose-bench/src/lib.rs",
        "crates/goose-test-utils/src/dst_unrelated.rs",
        "xtask/src/policy.rs",
    ] {
        assert!(!counts_unmanaged(path, false), "{path}");
    }
}

#[test]
fn rejects_new_wall_clock_sleeps_in_crate_tests() {
    const TEST: &str = "crates/goose-exec/tests/it/new.rs";
    for bad in [
        "fn f() { std::thread::sleep(D); }",
        "fn f() { ::std::thread::sleep(D); }",
        "use std::thread; #[test] fn f() { thread::sleep(D); }",
        "use std::thread::sleep; #[test] fn f() { sleep(D); }",
        "use std::thread::{self as t, spawn}; fn f() { t::sleep(D); }",
        "use std::thread::sleep as nap; fn f() { nap(D); }",
        "use std::thread::*; fn f() { sleep(D); }",
        "fn f() { retry(std::thread::sleep); }",
        "async fn f() { tokio::time::sleep(D).await; }",
        "use tokio::time; async fn f() { time::sleep(D).await; }",
        "async fn f() { tokio::select! { _ = tokio::time::sleep(D) => {} } }",
        "#[cfg(test)] mod tests { #[test] fn f() { std::thread::sleep(D); } }",
        // A paused clock covers only its own test, and only Tokio's sleep.
        "#[tokio::test(start_paused = true)] async fn f() {} async fn g() { tokio::time::sleep(D).await; }",
        "#[tokio::test(start_paused = true)] async fn f() { std::thread::sleep(D); }",
        "#[tokio::test(start_paused = false)] async fn f() { tokio::time::sleep(D).await; }",
    ] {
        let error = check_source(TEST, bad).unwrap_err();
        assert!(error.contains("do not wait on the wall clock"), "{error}");
        assert_eq!(
            wall_clock_sleep_sites(&rust_tokens(bad, false)).len(),
            1,
            "{bad}"
        );
    }
    for good in [
        "// std::thread::sleep(D)\n/* tokio::time::sleep(D) */ const S: &str = \"thread::sleep(D)\";",
        "const S: &str = stringify!(std::thread::sleep(D));",
        "use std::thread::sleep;",
        "fn sleep(d: D) {} fn f() { sleep(D); clock.sleep(D); SimClock::sleep(D); }",
        "use sim::sleep; fn f() { sleep(D); }",
        "use std::thread::*; fn f(sleep: bool) -> bool { sleep }",
        "async fn f() { tokio::time::timeout(D, work()).await; }",
        "#[tokio::test(flavor = \"current_thread\", start_paused = true)] #[ignore] async fn f() { tokio::time::sleep(D).await; }",
    ] {
        assert_eq!(check_source(TEST, good), Ok(()), "{good}");
    }
    let sleep = "fn f() { std::thread::sleep(D); }";
    for path in [
        "crates/goose-exec/benches/operators/main.rs",
        "crates/goose-bench/src/lib.rs",
        "xtask/tests/a.rs",
    ] {
        assert_eq!(check_source(path, sleep), Ok(()), "{path}");
    }

    assert!(
        TEST_WALL_CLOCK_SLEEP_ALLOWLIST.is_sorted_by(|a, b| a.0 < b.0),
        "sorted without duplicates"
    );
    let &(path, count) = TEST_WALL_CLOCK_SLEEP_ALLOWLIST.first().unwrap();
    assert_eq!(check_source(path, &sleep.repeat(count)), Ok(()));
    assert!(check_source(path, &sleep.repeat(count + 1)).is_err());
    assert!(check_source(path, &sleep.repeat(count - 1)).is_err());
}
