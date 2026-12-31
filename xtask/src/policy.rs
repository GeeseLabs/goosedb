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

//! Workspace dependency, architecture boundary, and source-code policy checks (`cargo x policy`).

pub mod allowlists;
pub mod deps;
pub mod globals;
pub mod memory;
pub mod source;
pub mod tokens;
pub mod unmanaged;

use std::collections::BTreeSet;
use std::process::Command;

use self::allowlists::CORE_CRATES;
use self::allowlists::HOST_BOUNDARIES;
use self::allowlists::LIBRARIES;
use self::allowlists::MAX_SRC_FILE_LINES;
use self::allowlists::NON_BLOCKING_SCAN_CURSORS;
use self::allowlists::PORTABLE_CORE;
use self::allowlists::SIMD_DISPATCH_BOUNDARY;
use self::allowlists::SRC_FILE_LINE_ALLOWLIST;
use self::allowlists::STD_LOCKS;
use self::allowlists::UNMANAGED_ALLOWLIST;
use self::globals::AMBIENT_GLOBAL_CONTEXT;
use self::globals::PROCESS_SINGLETONS;
use self::globals::TASK_LOCALS;
use self::globals::THREAD_LOCALS;
use self::globals::ambient_global_context_sites;
use self::globals::process_singleton_sites;
use self::globals::task_local_sites;
use self::globals::thread_local_sites;
use self::memory::DISCARDED_RESERVATIONS;
use self::memory::SPILL_DATA_POOL_CHARGES;
use self::memory::check_spill_isolation;
use self::memory::discarded_reservation_sites;
use self::memory::is_spill_isolation_path;
use self::source::CORE_NET;
use self::source::check_clean_sheet;
use self::source::check_core_io;
use self::source::check_host_source;
use self::source::check_src_cfg;
use self::source::check_src_directories;
use self::source::check_src_file_line_allowlist;
use self::source::check_src_file_lines;
use self::source::check_src_snapshot_path;
use self::source::crate_source_path;
use self::source::has_string_error;
use self::source::is_arch_feature_dispatch;
use self::source::is_forbidden_arch_intrinsics_or_asm;
use self::source::names_std_lock;
use self::source::test_module_paths;
use self::tokens::is_async_test_attribute;
use self::tokens::production_tokens;
use self::tokens::rust_tokens;
use self::tokens::source_violation;
use self::unmanaged::TEST_WALL_CLOCK_SLEEPS;
use self::unmanaged::check_unmanaged;
use self::unmanaged::check_unmanaged_allowlist;
use self::unmanaged::counts_unmanaged;
use self::unmanaged::is_crate_test_path;
use self::unmanaged::wall_clock_sleep_sites;

pub fn check() -> Result<(), String> {
    let metadata = crate::workspace::metadata()?;
    deps::check_workspace_manifest(&metadata.packages)?;
    for pkg in &metadata.packages {
        deps::dependencies(pkg)?;
    }
    deps::check_dev_dep_cycles(&metadata.packages, allowlists::DEV_DEP_CYCLE_ALLOWLIST)?;
    check_repository()?;
    println!("Workspace dependency and source policy checks passed.");
    Ok(())
}

pub fn check_source(path: &str, source: &str) -> Result<(), String> {
    check_file(path, source, false)
}

/// Checks one Rust source. A `test_only` file is declared by a test-only module, so the
/// library rules skip it; the host rules still apply.
pub fn check_file(path: &str, source: &str, test_only: bool) -> Result<(), String> {
    let mut parts = path.split('/');
    if parts.next() != Some("crates") {
        return Ok(());
    }
    if !HOST_BOUNDARIES.contains(&path) {
        check_host_source(path, source)?;
    }
    let Some(package) = parts.next() else {
        return Ok(());
    };
    if is_crate_test_path(path) {
        let sites = wall_clock_sleep_sites(&rust_tokens(source, false));
        return TEST_WALL_CLOCK_SLEEPS.check_sites(path, source, &sites);
    }
    if test_only || parts.next() != Some("src") {
        return Ok(());
    }
    let tokens = production_tokens(source);
    if CORE_CRATES.contains(&package) {
        check_core_io(path, source, &tokens)?;
    }
    DISCARDED_RESERVATIONS.check_sites(path, source, &discarded_reservation_sites(&tokens))?;
    check_spill_isolation(path, source, &tokens)?;
    if counts_unmanaged(path, test_only) {
        check_unmanaged(path, source, &tokens)?;
    }
    let library = LIBRARIES.contains(&package);
    let std_locks = STD_LOCKS.contains(&package);
    let portable_core = PORTABLE_CORE.contains(&package);
    for (index, token) in tokens.iter().enumerate() {
        let remaining = &tokens[index..];
        let violation = match remaining {
            [printer, bang, ..]
                if library
                    && matches!(printer.text, "println" | "eprintln")
                    && bang.text == "!" =>
            {
                Some("library output must use a return value or structured logging")
            }
            _ if library && has_string_error(remaining) => {
                Some("library errors must use a typed error")
            }
            _ if library && is_async_test_attribute(remaining) => {
                Some("async tests in library sources belong in a test-only module")
            }
            _ if !std_locks && names_std_lock(remaining) => {
                Some("use parking_lot::{Mutex, RwLock, Condvar} instead of std::sync locks")
            }
            _ if portable_core && is_forbidden_arch_intrinsics_or_asm(remaining) => {
                Some("core crates must not use std::arch, core::arch, or inline asm")
            }
            _ if portable_core
                && path != SIMD_DISPATCH_BOUNDARY
                && is_arch_feature_dispatch(remaining) =>
            {
                Some(
                    "core crates must stay architecture-agnostic (route feature dispatch through goose_common::simd)",
                )
            }
            [ident, ..]
                if matches!(
                    ident.text,
                    "block_in_place" | "block_on_io" | "block_on_cleanup_io"
                ) =>
            {
                Some(
                    "use channel/spawn onto goose-io (run_io / bounded channels) instead of block_in_place or block_on_io",
                )
            }
            [dot, method, open, ..]
                if library && dot.text == "." && method.text == "block_on" && open.text == "(" =>
            {
                Some(
                    "library crates must not call .block_on(..); submit futures to goose-io via run_io or bounded channels",
                )
            }
            [ident, ..]
                if NON_BLOCKING_SCAN_CURSORS.contains(&path)
                    && matches!(
                        ident.text,
                        "run_io" | "run_cleanup_io" | "try_get_chunks" | "get_chunks"
                    ) =>
            {
                Some(
                    "cooperative scan batch cursors must yield MorselPoll::PendingIo instead of blocking on run_io or get_chunks",
                )
            }
            _ => None,
        };
        if let Some(violation) = violation {
            return Err(source_violation(path, source, token.offset, violation));
        }
    }
    Ok(())
}

fn git_files(args: &[&str]) -> Result<Vec<String>, String> {
    let output = Command::new("git")
        .args(["ls-files", "-z"])
        .args(args)
        .output()
        .map_err(|error| error.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    let paths = String::from_utf8(output.stdout).map_err(|error| error.to_string())?;
    Ok(paths.split_terminator('\0').map(str::to_owned).collect())
}

fn check_repository() -> Result<(), String> {
    if std::path::Path::new("docs/rfcs").exists() {
        return Err("Clean-sheet source must not include docs/rfcs".to_owned());
    }
    let mut sources = Vec::new();
    let mut paths = git_files(&["--cached", "--others", "--exclude-standard", "--", "crates"])?;
    paths.retain(|path| std::path::Path::new(path).exists());
    check_src_directories(paths.iter().map(String::as_str))?;
    for path in paths {
        check_src_snapshot_path(&path)?;
        if path.ends_with(".rs") {
            let source =
                std::fs::read_to_string(&path).map_err(|error| format!("{path}: {error}"))?;
            check_src_cfg(&path, &source)?;
            sources.push((path, source));
        }
    }
    let test_modules: Vec<_> = sources
        .iter()
        .flat_map(|(path, source)| test_module_paths(path, source))
        .collect();
    let mut counted = BTreeSet::new();
    let mut checked_src = BTreeSet::new();
    for (path, source) in &sources {
        let test_only = test_modules.iter().any(|module| {
            module == path || (module.ends_with('/') && path.starts_with(module.as_str()))
        });
        check_file(path, source, test_only)?;
        if !test_only && crate_source_path(path).is_some() {
            check_src_file_lines(path, source)?;
            let tokens = production_tokens(source);
            TASK_LOCALS.check_sites(path, source, &task_local_sites(&tokens))?;
            THREAD_LOCALS.check_sites(path, source, &thread_local_sites(&tokens))?;
            PROCESS_SINGLETONS.check_sites(path, source, &process_singleton_sites(&tokens))?;
            AMBIENT_GLOBAL_CONTEXT.check_sites(
                path,
                source,
                &ambient_global_context_sites(&tokens),
            )?;
            checked_src.insert(path.as_str());
        }
        if counts_unmanaged(path, test_only) {
            counted.insert(path.as_str());
        }
    }
    check_unmanaged_allowlist(UNMANAGED_ALLOWLIST, &counted)?;
    check_src_file_line_allowlist(SRC_FILE_LINE_ALLOWLIST, MAX_SRC_FILE_LINES, &checked_src)?;
    CORE_NET.check_entries(&checked_src)?;
    DISCARDED_RESERVATIONS.check_entries(&checked_src)?;
    TASK_LOCALS.check_entries(&checked_src)?;
    THREAD_LOCALS.check_entries(&checked_src)?;
    PROCESS_SINGLETONS.check_entries(&checked_src)?;
    AMBIENT_GLOBAL_CONTEXT.check_entries(&checked_src)?;
    let checked_tests = sources
        .iter()
        .map(|(path, _)| path.as_str())
        .filter(|path| is_crate_test_path(path))
        .collect();
    TEST_WALL_CLOCK_SLEEPS.check_entries(&checked_tests)?;
    let checked_spill_src: BTreeSet<&str> = checked_src
        .iter()
        .copied()
        .filter(|path| is_spill_isolation_path(path))
        .collect();
    SPILL_DATA_POOL_CHARGES.check_entries(&checked_spill_src)?;
    for path in git_files(&[
        "--cached",
        "--others",
        "--exclude-standard",
        "--",
        "*.rs",
        "*.md",
    ])? {
        if !std::path::Path::new(&path).exists() {
            continue;
        }
        let source = std::fs::read_to_string(&path).map_err(|error| format!("{path}: {error}"))?;
        check_clean_sheet(&path, &source)?;
    }
    Ok(())
}
