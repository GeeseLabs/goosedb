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

use x::policy::allowlists::CORE_CRATES;
use x::policy::allowlists::CORE_NET_ALLOWLIST;
use x::policy::allowlists::HOST_BOUNDARIES;
use x::policy::allowlists::NON_BLOCKING_SCAN_CURSORS;
use x::policy::allowlists::SIMD_DISPATCH_BOUNDARY;
use x::policy::check_file;
use x::policy::check_source;
use x::policy::source::check_clean_sheet;
use x::policy::source::check_core_io;
use x::policy::source::check_src_cfg;
use x::policy::source::check_src_directories;
use x::policy::source::check_src_snapshot_path;
use x::policy::source::module_directory;
use x::policy::source::test_module_paths;
use x::policy::tokens::cfg_test_only;
use x::policy::tokens::production_tokens;
use x::policy::tokens::rust_tokens;

const LIB: &str = "crates/goose-exec/src/lib.rs";

#[test]
fn rejects_host_dependencies_outside_the_explicit_boundaries() {
    for source in [
        "env::var(\"KEY\")",
        "std::env :: var_os(\"KEY\")",
        "env::vars()",
        "env::vars_os()",
        "env::home_dir()",
        "SystemTime::now()",
        "thread::available_parallelism()",
        "#[expect(clippy::disallowed_methods, reason = \"test\")] fn f() {}",
        "#[allow(clippy::disallowed_methods)] fn f() {}",
        &format!(
            "const CGROUP: &str = \"{}\";",
            ["/sys", "/fs", "/cgroup"].concat()
        ),
    ] {
        for path in [
            LIB,
            "crates/goose-cli/src/main.rs",
            "crates/goose-exec/tests/a.rs",
        ] {
            assert!(check_source(path, source).is_err(), "{path}: {source}");
        }
        for path in HOST_BOUNDARIES {
            assert!(check_source(path, source).is_ok(), "{path}: {source}");
        }
    }
    assert!(check_source(LIB, "host.available_parallelism()").is_ok());
}

#[test]
fn ignores_literal_comments_and_test_items() {
    let source = r####"
        // println!("no");
        /* outer /* env::vars() */ eprintln!("no") */
        const SOURCE: &str = r###"env::var("KEY"); println!("no")"###;
        const ESCAPED: &str = "eprintln!(\"no\")";
        #[cfg(test)]
        #[path = "example.rs"]
        mod fixtures {
            fn probe() -> Result<(), String> { println!("hello"); }
        }
        #[test]
        fn another_probe() { println!("no"); }
        fn run() -> Result<(), TypedError> { Ok(()) }
    "####;
    assert!(check_source(LIB, source).is_ok());
    let source = "#![cfg(test)]\nfn f() { println!(\"ok\"); }";
    assert!(check_source(LIB, source).is_ok());
    let source = "mod fixtures { #![cfg(test)] fn f() { println!(\"ok\"); } }";
    assert!(check_source(LIB, source).is_ok());
    assert!(
        check_source(
            LIB,
            &format!("{source} fn run() {{ println!(\"wrong\"); }}")
        )
        .is_err()
    );
}

#[test]
fn detects_direct_output_and_string_errors_in_library_sources() {
    for source in [
        "println!(\"wrong\")",
        "eprintln!(\"wrong\")",
        "fn run() -> Result<Vec<(u8, u8)>, String> { todo!() }",
        "fn run() -> Result<(), std::string::String,> { todo!() }",
    ] {
        assert!(check_source(LIB, source).is_err(), "{source}");
        assert!(check_source("crates/goose-cli/src/main.rs", source).is_ok());
    }
    assert!(check_source(LIB, "fn run() -> Result<String, TypedError> { todo!() }").is_ok());
}

#[test]
fn classifies_compound_test_cfg_predicates() {
    for (predicate, test_only) in [
        ("test", true),
        ("all(test, unix)", true),
        ("all(target_os = \"linux\", test)", true),
        ("all(test, any(unix, windows),)", true),
        ("any(test, all(test, unix))", true),
        ("any(test, feature = \"test-utils\")", false),
        ("not(test)", false),
        ("all(not(test), unix)", false),
        ("any()", false),
        ("unix", false),
    ] {
        let tokens = rust_tokens(predicate, false);
        assert_eq!(cfg_test_only(&tokens), test_only, "{predicate}");
    }
}

#[test]
fn strips_compound_test_scopes_but_keeps_feature_gated_code() {
    for source in [
        "#[cfg(all(test, unix))] mod tests { fn f() { println!(\"ok\"); } }",
        "#[cfg(any(test, all(test, unix)))] fn f() { println!(\"ok\"); }",
        "#![cfg(all(test, target_os = \"linux\"))]\nfn f() { println!(\"ok\"); }",
        "mod m { #![cfg(all(unix, test))] fn f() { println!(\"ok\"); } }",
    ] {
        assert!(check_source(LIB, source).is_ok(), "{source}");
    }
    for source in [
        "#[cfg(any(test, feature = \"test-utils\"))] fn f() { println!(\"no\"); }",
        "#[cfg(not(test))] fn f() { println!(\"no\"); }",
        "mod m { #![cfg(any(test, unix))] fn f() { println!(\"no\"); } }",
    ] {
        assert!(check_source(LIB, source).is_err(), "{source}");
    }
}

#[test]
fn rejects_async_tests_outside_test_scopes_in_library_sources() {
    let stray = "#[tokio::test(flavor = \"multi_thread\")] async fn probe() {}";
    assert!(check_source(LIB, stray).is_err());
    assert!(check_source(LIB, "#[tokio::test] async fn probe() {}").is_err());
    assert!(check_source("crates/goose-cli/src/main.rs", stray).is_ok());
    assert!(check_source("crates/goose-exec/tests/a.rs", stray).is_ok());
    assert!(check_file(LIB, stray, true).is_ok());
    for scope in ["cfg(test)", "cfg(all(test, unix))"] {
        let source = format!("#[{scope}] mod tests {{ {stray} }}");
        assert!(check_source(LIB, &source).is_ok(), "{source}");
    }
}

#[test]
fn rejects_disallowed_type_suppressions_outside_the_host_boundary() {
    for source in [
        "#[allow(clippy::disallowed_types)] fn f() {}",
        "#[expect(clippy::disallowed_types, reason = \"test\")] fn f() {}",
    ] {
        assert!(check_source(LIB, source).is_err(), "{source}");
        assert!(check_source("crates/goose-exec/tests/a.rs", source).is_err());
        for path in HOST_BOUNDARIES {
            assert!(check_source(path, source).is_ok(), "{path}: {source}");
        }
    }
}

#[test]
fn resolves_test_only_module_files() {
    let source = r#"
        #[cfg(test)]
        mod tests;
        #[cfg(all(test, unix))]
        pub(crate) mod unix_tests;
        #[cfg(test)]
        #[path = "fixtures/data.rs"]
        mod data;
        #[cfg(any(test, feature = "test-utils"))]
        pub mod sim;
        mod production;
        mod inline { #[cfg(test)] mod nested; }
    "#;
    assert_eq!(
        test_module_paths("crates/goose-io/src/lib.rs", source),
        [
            "crates/goose-io/src/tests.rs",
            "crates/goose-io/src/tests/",
            "crates/goose-io/src/unix_tests.rs",
            "crates/goose-io/src/unix_tests/",
            "crates/goose-io/src/fixtures/data.rs",
        ]
    );
    assert_eq!(
        test_module_paths("crates/goose-io/src/caching.rs", "#[cfg(test)] mod tests;"),
        [
            "crates/goose-io/src/caching/tests.rs",
            "crates/goose-io/src/caching/tests/"
        ]
    );
    assert_eq!(
        module_directory("crates/goose-io/src/object_store/mod.rs"),
        "crates/goose-io/src/object_store"
    );
}

#[test]
fn rejects_std_locks_outside_foundation_crates() {
    for source in [
        "use std::sync::Mutex;",
        "use ::std::sync::RwLock;",
        "use std::sync::Condvar;",
        "use std::sync::{Arc, Mutex};",
        "use std::{collections::HashMap, sync::{Arc, RwLock}};",
        "struct S { m: std::sync::Mutex<u8> }",
        "fn f() { let m = std::sync::RwLock::new(0); }",
    ] {
        for path in [
            LIB,
            "crates/goose-io/src/lib.rs",
            "crates/goose-cli/src/main.rs",
            "crates/goose-bench/src/bin/ssb/main.rs",
        ] {
            assert!(check_source(path, source).is_err(), "{path}: {source}");
        }
        for path in [
            "crates/goose-common/src/global.rs",
            "crates/goose-vector/src/scan_budget.rs",
            "crates/goose-io/tests/it/main.rs",
            "crates/goose-io/examples/tpchgen.rs",
        ] {
            assert!(check_source(path, source).is_ok(), "{path}: {source}");
        }
        assert!(check_file(LIB, source, true).is_ok(), "{source}");
        let scoped = format!("#[cfg(test)] mod tests {{ {source} }}");
        assert!(check_source(LIB, &scoped).is_ok(), "{scoped}");
    }
    for source in [
        "use parking_lot::Mutex;",
        "use std::sync::Arc;",
        "use std::sync::{atomic::AtomicU64, Arc, OnceLock};",
        "use std::sync::mpsc;",
        "use asyncband::mutex::Mutex;",
        "// std::sync::Mutex",
        "const DOC: &str = \"std::sync::Mutex\";",
    ] {
        assert!(check_source(LIB, source).is_ok(), "{source}");
    }
}

#[test]
fn rejects_arch_specific_code_in_portable_core_crates() {
    for source in [
        "#[cfg(target_arch = \"x86_64\")] fn f() {}",
        "fn f() -> bool { cfg!(target_arch = \"aarch64\") }",
        "#[target_feature(enable = \"avx2\")] fn f() {}",
        "use std::arch::x86_64::_mm_prefetch;",
        "use core::arch::aarch64;",
        "use std::{ptr, arch::x86_64::_mm_prefetch};",
        "use core::{arch};",
        "fn f() { unsafe { asm!(\"nop\"); } }",
        "fn f() -> bool { is_x86_feature_detected!(\"avx2\") }",
        "fn f() -> bool { is_aarch64_feature_detected!(\"neon\") }",
    ] {
        for path in [
            LIB,
            "crates/goose-vector/src/lib.rs",
            "crates/goose-io/src/lib.rs",
        ] {
            assert!(check_source(path, source).is_err(), "{path}: {source}");
        }
        assert!(
            check_source("crates/goose-dataframe/src/allocator.rs", source).is_ok(),
            "{source}"
        );
        assert!(
            check_source("crates/goose-cli/src/profile.rs", source).is_ok(),
            "{source}"
        );
        assert!(check_file(LIB, source, true).is_ok(), "{source}");
    }
    for source in [
        "#[cfg(target_endian = \"little\")] fn f() {}",
        "#[cfg(target_pointer_width = \"64\")] fn f() {}",
        "#[cfg(unix)] fn f() {}",
        "// std::arch::x86_64",
        "const DOC: &str = \"target_arch\";",
    ] {
        assert!(check_source(LIB, source).is_ok(), "{source}");
    }
    // `crates/goose-common/src/simd.rs` is the sole core file permitted to use
    // `target_arch`, `target_feature`, and `is_*_feature_detected!`, while raw
    // `std::arch` / `core::arch` intrinsics and inline assembly stay forbidden.
    for allowed in [
        "#[cfg(target_arch = \"x86_64\")] fn f() {}",
        "#[target_feature(enable = \"avx2\")] unsafe fn f() {}",
        "fn f() -> bool { std::is_x86_feature_detected!(\"avx2\") }",
    ] {
        assert!(
            check_source(SIMD_DISPATCH_BOUNDARY, allowed).is_ok(),
            "{allowed}"
        );
    }
    for forbidden in [
        "use std::arch::x86_64::_mm_prefetch;",
        "use core::arch::aarch64;",
        "use std::{ptr, arch::x86_64::_mm_prefetch};",
        "fn f() { unsafe { asm!(\"nop\"); } }",
    ] {
        assert!(
            check_source(SIMD_DISPATCH_BOUNDARY, forbidden).is_err(),
            "{forbidden}"
        );
    }
}

#[test]
fn flags_case_insensitive_clean_sheet_wording() {
    let phrase = ["InSpIrEd", "BY"].join(" ");
    assert!(check_clean_sheet("README.md", &format!("First line\n{phrase} a design")).is_err());
    assert!(check_clean_sheet("README.md", "Goose uses columnar execution.").is_ok());
}

#[test]
fn rejects_block_in_place_and_ad_hoc_block_on_in_library_sources() {
    for source in [
        "fn f() { tokio::task::block_in_place(|| 1); }",
        "use tokio::task::block_in_place;",
        "fn f() { goose_io::block_on_io(async {}); }",
        "fn f() { block_on_cleanup_io(async {}); }",
    ] {
        for path in [
            LIB,
            "crates/goose-io/src/object_store.rs",
            "crates/goose-control/src/http_server/jobs.rs",
            "crates/goose-cli/src/main.rs",
        ] {
            assert!(check_source(path, source).is_err(), "{path}: {source}");
        }
        assert!(check_file(LIB, source, true).is_ok(), "{source}");
    }

    for source in [
        "fn f(rt: &tokio::runtime::Runtime) { rt.block_on(async {}); }",
        "fn f() { tokio::runtime::Handle::current().block_on(async {}); }",
    ] {
        for path in [
            LIB,
            "crates/goose-io/src/object_store.rs",
            "crates/goose-dataframe/src/database.rs",
            "crates/goose-control/src/http_server/jobs.rs",
        ] {
            assert!(check_source(path, source).is_err(), "{path}: {source}");
        }
        assert!(
            check_source("crates/goose-cli/src/main.rs", source).is_ok(),
            "{source}"
        );
        let test_fn = format!("#[test] {source}");
        assert!(check_source(LIB, &test_fn).is_ok(), "{test_fn}");
    }

    for source in [
        "fn f() { crate::run_io(async {}); }",
        "fn f(t: &PrefetchMorselTicket) { let _ = t.try_get_chunks(); }",
        "fn f(t: &PrefetchMorselTicket) { let _ = t.get_chunks(); }",
    ] {
        for path in NON_BLOCKING_SCAN_CURSORS {
            assert!(
                check_source(path, source).is_err(),
                "{path} accepts {source}"
            );
        }
    }
}

#[test]
fn rejects_test_conditions_in_crate_sources() {
    for attr in [
        "#[cfg(test)]",
        "#![cfg(test)]",
        r#"#[cfg(any(test, feature = "test-utils"))]"#,
        "#[cfg(all(unix, test))]",
        "#[cfg(not(test))]",
        "#[cfg_attr(test, allow(dead_code))]",
        "#![cfg_attr(any(unix, all(test, windows)), inline)]",
        "#[cfg_attr(unix, inline, cfg(not(test)))]",
        "#[cfg_attr(unix, cfg_attr(test, inline))]",
        "# /* comment */ [cfg ( /* comment */ test )]",
    ] {
        let error = check_src_cfg(LIB, &format!("\n{attr}")).unwrap_err();
        assert!(error.starts_with(&format!("{LIB}:2:")), "{error}");
        assert!(error.contains("tests/") && error.contains("test-utils"));
    }
    assert!(check_src_cfg("crates/example/src/a/b.rs", "#[cfg(test)]").is_err());
}

#[test]
fn accepts_features_literals_and_tests_outside_crate_sources() {
    for source in [
        r#"#[cfg(feature = "test-utils")]"#,
        r#"#[cfg(feature = "credential-test-fixtures")]"#,
        r#"#[cfg(feature = "test")]"#,
        "#[cfg(debug_assertions)]",
        "#[cfg_attr(unix, test)]",
        "#![cfg_attr(unix, allow(test))]",
        "// #[cfg(test)]\n/* #![cfg_attr(test, inline)] */",
        r##"const S: &str = "#[cfg(test)]"; const R: &str = r#"#![cfg(test)]"#;"##,
    ] {
        assert!(check_src_cfg(LIB, source).is_ok(), "{source}");
    }
    for path in ["crates/example/tests/unit.rs", "xtask/src/policy.rs"] {
        assert!(check_src_cfg(path, "#[cfg(test)]").is_ok(), "{path}");
    }
}

#[test]
fn rejects_single_files_and_single_child_directories_under_src() {
    for paths in [
        vec!["crates/example/src/a/only.rs"],
        vec!["crates/example/src/a/b/x.rs", "crates/example/src/a/b/y.rs"],
    ] {
        let error = check_src_directories(paths).unwrap_err();
        assert!(error.starts_with("crates/example/src/a:"), "{error}");
    }
    assert!(
        check_src_directories([
            "crates/example/src/a/file.rs",
            "crates/example/src/a/b/only.rs",
        ])
        .unwrap_err()
        .starts_with("crates/example/src/a/b:")
    );
}

#[test]
fn counts_direct_entries_only_below_crate_source_roots() {
    check_src_directories([
        "crates/minimal/src/lib.rs",
        "crates/example/src/a/file.rs",
        "crates/example/src/a/b/x.rs",
        "crates/example/src/a/b/data.txt",
        "crates/example/tests/common/mod.rs",
        "crates/example/tests/snapshots/only.snap",
        "xtask/src/a/only.rs",
    ])
    .unwrap();
}

#[test]
fn rejects_snapshots_under_crate_src_directories() {
    for bad in [
        "crates/goose-optimizer/src/snapshots/foo.snap",
        "crates/goose-optimizer/src/rules/join_reorder/snapshots/bar.snap",
        "crates/goose-sql/src/syntax/parser/snapshots/baz.snap",
        "crates/goose-ir/src/inline.snap",
    ] {
        assert!(check_src_snapshot_path(bad).is_err(), "{bad}");
    }
    for good in [
        "crates/goose-optimizer/tests/snapshots/foo.snap",
        "crates/goose-sql/tests/snapshots/bar.snap",
        "tests/optimizer/pushdown.snap",
    ] {
        assert!(check_src_snapshot_path(good).is_ok(), "{good}");
    }
}

#[test]
fn core_io_is_confined_to_edges_and_tests() {
    for package in CORE_CRATES {
        let path = format!("crates/{package}/src/example.rs");
        for source in [
            "use std::fs::File as Output;",
            "use std::{io, net::{TcpStream as Stream}};",
            "use std::{fs as _};",
            "use std as host; use host as os; fn f() { os::fs::read(p); }",
            "extern crate std as host; use host::net;",
            "use ::std::r#fs;",
            "use std::*;",
        ] {
            assert!(check_source(&path, source).is_err(), "{path}: {source}");
        }
        assert!(check_source(&path, "use std::io::Write; // std::net").is_ok());
    }
    for path in [
        "crates/goose-distributed/src/lib.rs",
        "crates/goose-session/src/context.rs",
        "crates/goose-exec/tests/io.rs",
    ] {
        assert!(check_source(path, "use std::{fs, net};").is_ok());
    }
}

#[test]
fn tcp_allowances_are_exact_and_never_permit_filesystem_access() {
    assert!(CORE_NET_ALLOWLIST.is_empty());
    assert!(CORE_NET_ALLOWLIST.is_sorted_by(|a, b| a.0 < b.0));
    for &(path, count) in CORE_NET_ALLOWLIST {
        let source = "use std::net::TcpStream;".repeat(count);
        let check = |s: &str| check_core_io(path, s, &production_tokens(s));
        assert!(check(&source).is_ok());
        assert!(check("").is_err());
        assert!(check(&format!("{source} use std::net::Shutdown;")).is_err());
        assert!(check(&format!("{source} use std::{{fs, io}};")).is_err());
    }
}

#[test]
fn src_file_lines_policy_enforces_limit_and_one_way_ceiling() {
    let make_lines = |n: usize| "let _ = 1;\n".repeat(n);
    let path = "crates/goose-exec/src/example.rs";
    let legacy = "crates/goose-exec/src/legacy.rs";
    let allowlist = &[(legacy, 2000usize)];

    assert!(
        x::policy::source::check_src_file_lines_with_allowlist(
            path,
            &make_lines(1499),
            1500,
            allowlist
        )
        .is_ok()
    );
    assert!(
        x::policy::source::check_src_file_lines_with_allowlist(
            path,
            &make_lines(1500),
            1500,
            allowlist
        )
        .is_err()
    );
    assert!(
        x::policy::source::check_src_file_lines_with_allowlist(
            "crates/goose-exec/tests/large_test.rs",
            &make_lines(2000),
            1500,
            allowlist
        )
        .is_ok()
    );
    // Allowlisted legacy file enforces a one-way ceiling (shrinking never fails).
    assert!(
        x::policy::source::check_src_file_lines_with_allowlist(
            legacy,
            &make_lines(2000),
            1500,
            allowlist
        )
        .is_ok()
    );
    assert!(
        x::policy::source::check_src_file_lines_with_allowlist(
            legacy,
            &make_lines(1569),
            1500,
            allowlist
        )
        .is_ok()
    );
    assert!(
        x::policy::source::check_src_file_lines_with_allowlist(
            legacy,
            &make_lines(1490),
            1500,
            allowlist
        )
        .is_ok()
    );
    assert!(
        x::policy::source::check_src_file_lines_with_allowlist(
            legacy,
            &make_lines(2001),
            1500,
            allowlist
        )
        .is_err()
    );

    let present: std::collections::BTreeSet<&str> = [legacy].into_iter().collect();
    assert!(x::policy::source::check_src_file_line_allowlist(allowlist, 1500, &present).is_ok());
    let empty = std::collections::BTreeSet::new();
    assert!(x::policy::source::check_src_file_line_allowlist(allowlist, 1500, &empty).is_err());
    assert!(
        x::policy::source::check_src_file_line_allowlist(&[(legacy, 1499)], 1500, &present)
            .is_err()
    );
}
