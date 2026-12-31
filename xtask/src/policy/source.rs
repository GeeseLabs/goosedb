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

//! Source-level host boundary, purity, layout, `cfg(test)`, and clean-sheet policy checks.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::policy::allowlists::CORE_NET_ALLOWLIST;
use crate::policy::allowlists::MAX_SRC_FILE_LINES;
use crate::policy::allowlists::Ratchet;
use crate::policy::allowlists::SRC_FILE_LINE_ALLOWLIST;
use crate::policy::tokens::Imports;
use crate::policy::tokens::Token;
use crate::policy::tokens::after_pair;
use crate::policy::tokens::cfg_arguments;
use crate::policy::tokens::inert_macro_end;
use crate::policy::tokens::is_word;
use crate::policy::tokens::rust_tokens;
use crate::policy::tokens::source_violation;
use crate::policy::tokens::starts_with;
use crate::policy::tokens::test_cfg;
use crate::policy::tokens::text_at;

pub fn has_string_error(tokens: &[Token<'_>]) -> bool {
    if !starts_with(tokens, &["Result", "<"]) {
        return false;
    }
    let mut depth = 1;
    let mut comma = None;
    let mut index = 2;
    while index < tokens.len() {
        match tokens[index].text {
            "<" => depth += 1,
            ">" if tokens[index - 1].text != "-" => {
                depth -= 1;
                if depth == 0 {
                    return comma.is_some_and(|comma| {
                        let mut error: Vec<_> = tokens[comma + 1..index]
                            .iter()
                            .map(|token| token.text)
                            .collect();
                        if error.last() == Some(&",") {
                            error.pop();
                        }
                        matches!(
                            error.as_slice(),
                            ["String"] | ["std" | "alloc", ":", ":", "string", ":", ":", "String"]
                        )
                    });
                }
            }
            "(" => {
                index = after_pair(tokens, index, "(", ")");
                continue;
            }
            "[" => {
                index = after_pair(tokens, index, "[", "]");
                continue;
            }
            "," if depth == 1 && comma.is_none() => comma = Some(index),
            _ => {}
        }
        index += 1;
    }
    false
}

fn is_lock(token: &Token<'_>) -> bool {
    matches!(token.text, "Mutex" | "RwLock" | "Condvar")
}

/// Matches a lock after `sync::`, either directly or in a `{..}` import group.
fn sync_lock(tokens: &[Token<'_>]) -> bool {
    match tokens.first().map(|token| token.text) {
        Some("{") => tokens[..after_pair(tokens, 0, "{", "}")]
            .iter()
            .any(is_lock),
        _ => tokens.first().is_some_and(is_lock),
    }
}

/// Matches a path to a `std::sync` lock: `std::sync::Mutex`, `std::sync::{Arc, Mutex}`, or
/// `std::{sync::Mutex}`.
pub fn names_std_lock(tokens: &[Token<'_>]) -> bool {
    if !starts_with(tokens, &["std", ":", ":"]) {
        return false;
    }
    let path = &tokens[3..];
    if starts_with(path, &["sync", ":", ":"]) {
        return sync_lock(&path[3..]);
    }
    if !starts_with(path, &["{"]) {
        return false;
    }
    let group = &path[..after_pair(path, 0, "{", "}")];
    (0..group.len()).any(|index| {
        starts_with(&group[index..], &["sync", ":", ":"]) && sync_lock(&group[index + 3..])
    })
}

/// Matches raw architecture intrinsics (`std::arch`, `core::arch`) or inline assembly,
/// which are prohibited everywhere in portable core crates (including `simd.rs`).
pub fn is_forbidden_arch_intrinsics_or_asm(tokens: &[Token<'_>]) -> bool {
    let is_arch_path = |path: &[Token<'_>]| {
        if starts_with(path, &["arch", ":", ":"])
            || matches!(path, [single] if single.text == "arch")
        {
            return true;
        }
        if !starts_with(path, &["{"]) {
            return false;
        }
        let group = &path[..after_pair(path, 0, "{", "}")];
        (0..group.len()).any(|index| {
            starts_with(&group[index..], &["arch", ":", ":"])
                || (group[index].text == "arch"
                    && matches!(group.get(index + 1).map(|t| t.text), Some("," | "}" | "as")))
        })
    };
    match tokens {
        [root, c1, c2, rest @ ..]
            if matches!(root.text, "std" | "core") && c1.text == ":" && c2.text == ":" =>
        {
            starts_with(rest, &["arch"]) || is_arch_path(rest)
        }
        [mac, bang, ..]
            if bang.text == "!" && matches!(mac.text, "asm" | "global_asm" | "naked_asm") =>
        {
            true
        }
        _ => false,
    }
}

/// Matches CPU-architecture feature-tier gates (`target_arch`, `target_feature`,
/// `is_*_feature_detected!`), permitted only inside `SIMD_DISPATCH_BOUNDARY`.
pub fn is_arch_feature_dispatch(tokens: &[Token<'_>]) -> bool {
    match tokens {
        [ident, ..] if matches!(ident.text, "target_arch" | "target_feature") => true,
        [mac, bang, ..]
            if bang.text == "!"
                && mac.text.starts_with("is_")
                && mac.text.ends_with("_feature_detected") =>
        {
            true
        }
        _ => false,
    }
}

pub fn check_host_source(path: &str, source: &str) -> Result<(), String> {
    let cgroup = ["/sys", "/fs", "/cgroup"].concat();
    let tokens = rust_tokens(source, true);
    for (index, token) in tokens.iter().enumerate() {
        let remaining = &tokens[index..];
        let violation = match remaining {
            [scope, first, second, function, ..]
                if first.text == ":"
                    && second.text == ":"
                    && match scope.text {
                        "env" => matches!(
                            function.text,
                            "var" | "var_os" | "vars" | "vars_os" | "home_dir"
                        ),
                        "SystemTime" => function.text == "now",
                        "thread" => function.text == "available_parallelism",
                        _ => false,
                    } =>
            {
                Some("host calls must use GlobalContext")
            }
            _ if token.text.contains(&cgroup) => Some("cgroup paths belong in GlobalContext"),
            _ if matches!(token.text, "disallowed_methods" | "disallowed_types") => {
                Some("disallowed method and type suppressions belong in the host boundary")
            }
            _ => None,
        };
        if let Some(violation) = violation {
            return Err(source_violation(path, source, token.offset, violation));
        }
    }
    Ok(())
}

pub fn check_clean_sheet(path: &str, source: &str) -> Result<(), String> {
    let phrase = ["inspired", "by"].join(" ");
    if let Some(line) = source
        .lines()
        .position(|line| line.to_ascii_lowercase().contains(&phrase))
    {
        return Err(format!(
            "{path}:{}: clean-sheet wording violation",
            line + 1
        ));
    }
    Ok(())
}

/// Directory that holds the files of child modules declared in `path`.
pub fn module_directory(path: &str) -> String {
    let (directory, file) = path.rsplit_once('/').unwrap_or(("", path));
    if matches!(file, "lib.rs" | "main.rs" | "mod.rs") || directory.ends_with("/src/bin") {
        directory.to_owned()
    } else {
        format!("{directory}/{}", file.trim_end_matches(".rs"))
    }
}

/// Files and directory prefixes (ending in `/`) of the top-level `mod name;` declarations
/// in `source` that are compiled only for tests.
pub fn test_module_paths(path: &str, source: &str) -> Vec<String> {
    let tokens = rust_tokens(source, true);
    let mut found = Vec::new();
    let mut depth = 0_usize;
    let mut index = 0;
    while index < tokens.len() {
        if let Some(end) = inert_macro_end(&tokens, index) {
            index = end;
            continue;
        }
        if depth > 0 || !starts_with(&tokens[index..], &["#", "["]) {
            match tokens[index].text {
                "{" => depth += 1,
                "}" => depth = depth.saturating_sub(1),
                _ => {}
            }
            index += 1;
            continue;
        }
        let mut test_only = false;
        let mut file = None;
        while starts_with(&tokens[index..], &["#", "["]) {
            let end = after_pair(&tokens, index + 1, "[", "]");
            let attribute = &tokens[index..end];
            test_only |= test_cfg(attribute).is_some_and(|(len, _)| len == attribute.len());
            if let [_, _, name, equals, value, _] = attribute
                && name.text == "path"
                && equals.text == "="
            {
                file = value
                    .text
                    .strip_prefix('"')
                    .and_then(|value| value.strip_suffix('"'));
            }
            index = end;
        }
        if tokens.get(index).is_some_and(|token| token.text == "pub") {
            index += 1;
            if tokens.get(index).is_some_and(|token| token.text == "(") {
                index = after_pair(&tokens, index, "(", ")");
            }
        }
        if let [keyword, name, semicolon, ..] = &tokens[index.min(tokens.len())..]
            && test_only
            && keyword.text == "mod"
            && semicolon.text == ";"
        {
            match file {
                Some(file) => {
                    let directory = path.rsplit_once('/').map_or("", |(directory, _)| directory);
                    found.push(format!("{directory}/{file}"));
                }
                None => {
                    let directory = module_directory(path);
                    found.push(format!("{directory}/{}.rs", name.text));
                    found.push(format!("{directory}/{}/", name.text));
                }
            }
        }
    }
    found
}

pub fn crate_source_path(path: &str) -> Option<&str> {
    let (_, relative) = path.strip_prefix("crates/")?.split_once('/')?;
    relative.strip_prefix("src/")
}

fn uses_test_cfg(attribute: &[Token<'_>]) -> bool {
    let [name, open, args @ .., close] = attribute else {
        return false;
    };
    if !matches!(name.text, "cfg" | "cfg_attr") || open.text != "(" || close.text != ")" {
        return false;
    }
    let arguments = cfg_arguments(args);
    let Some((predicate, attributes)) = arguments.split_first() else {
        return false;
    };
    // Only the first argument is a predicate. Later attributes may have their own conditions.
    predicate
        .iter()
        .enumerate()
        .any(|(i, token)| token.text == "test" && text_at(predicate, i + 1) != "=")
        || attributes.iter().any(|attr| uses_test_cfg(attr))
}

pub fn check_src_cfg(path: &str, source: &str) -> Result<(), String> {
    if crate_source_path(path).is_none() {
        return Ok(());
    }
    let tokens = rust_tokens(source, true);
    for (index, token) in tokens.iter().enumerate() {
        if token.text != "#" {
            continue;
        }
        let open = index + 1 + usize::from(text_at(&tokens, index + 1) == "!");
        if text_at(&tokens, open) != "[" {
            continue;
        }
        let end = after_pair(&tokens, open, "[", "]");
        if end > open + 1 && uses_test_cfg(&tokens[open + 1..end - 1]) {
            return Err(source_violation(
                path,
                source,
                token.offset,
                r#"move unit tests to the crate's tests/ directory and gate test helpers with #[cfg(feature = "test-utils")]"#,
            ));
        }
    }
    Ok(())
}

pub fn check_src_directories<'a>(paths: impl IntoIterator<Item = &'a str>) -> Result<(), String> {
    let mut entries = BTreeMap::new();
    for path in paths {
        let Some(relative) = crate_source_path(path) else {
            continue;
        };
        let mut current = path;
        for _ in relative.matches('/') {
            let (parent, child) = current.rsplit_once('/').unwrap();
            entries
                .entry(parent)
                .or_insert_with(BTreeSet::new)
                .insert(child);
            current = parent;
        }
    }
    for (directory, children) in entries {
        if children.len() <= 1 {
            return Err(format!(
                "{directory}: flatten this single-entry source directory into its parent"
            ));
        }
    }
    Ok(())
}

pub const CORE_NET: Ratchet<'_> = Ratchet {
    name: "CORE_NET_ALLOWLIST",
    allowlist: CORE_NET_ALLOWLIST,
    calls: "std::net",
    rule: "core crates must not add std::net references",
};

/// Check direct paths and grouped imports, including aliases of the standard library.
pub fn check_core_io(path: &str, source: &str, tokens: &[Token<'_>]) -> Result<(), String> {
    let mut network = Vec::new();
    let imports = Imports::collect(tokens);
    let mut index = 0;
    while let Some(token) = tokens.get(index) {
        if let Some(end) = inert_macro_end(tokens, index) {
            index = end;
            continue;
        }
        let rest = &tokens[index..];
        index += 1;
        if !is_word(token) || !starts_with(&rest[1..], &[":", ":"]) {
            continue;
        }
        let module = text_at(rest, 3);
        if !matches!(module, "fs" | "net" | "*" | "{") {
            continue;
        }
        if token.text != "std"
            && !imports
                .expand(&[token.text])
                .iter()
                .any(|p| p.as_slice() == ["std"])
        {
            continue;
        }
        for item in Imports::tree_paths(rest, 3) {
            match item.as_slice() {
                [] | ["fs", ..] => {
                    return Err(source_violation(
                        path,
                        source,
                        token.offset,
                        "core crates must not use std::fs or import std::*",
                    ));
                }
                ["net", ..] => network.push(token.offset),
                _ => {}
            }
        }
    }
    CORE_NET.check_sites(path, source, &network)
}

pub fn check_src_snapshot_path(path: &str) -> Result<(), String> {
    if path.contains("/src/") && (path.ends_with(".snap") || path.contains("/snapshots/")) {
        return Err(format!(
            "{path}: snapshot files must live under crate tests/ rather than src/"
        ));
    }
    Ok(())
}

pub fn check_src_file_lines(path: &str, source: &str) -> Result<(), String> {
    check_src_file_lines_with_allowlist(path, source, MAX_SRC_FILE_LINES, SRC_FILE_LINE_ALLOWLIST)
}

pub fn check_src_file_lines_with_allowlist(
    path: &str,
    source: &str,
    max_lines: usize,
    allowlist: &[(&str, usize)],
) -> Result<(), String> {
    if crate_source_path(path).is_none() {
        return Ok(());
    }
    let lines = source.lines().count();
    let allowed = allowlist
        .iter()
        .find(|(entry, _)| *entry == path)
        .map(|&(_, limit)| limit);
    match allowed {
        None => {
            if lines >= max_lines {
                return Err(format!(
                    "{path}: production source file has {lines} lines (limit is < {max_lines}); split cohesive submodules instead"
                ));
            }
        }
        Some(limit) => {
            if lines > limit {
                return Err(format!(
                    "{path}: production source file grew to {lines} lines (ratchet ceiling is {limit} in SRC_FILE_LINE_ALLOWLIST in xtask/src/policy/allowlists.rs)"
                ));
            }
            if lines < max_lines {
                return Err(format!(
                    "{path}: production source file is now {lines} lines (< {max_lines}); remove its entry from SRC_FILE_LINE_ALLOWLIST in xtask/src/policy/allowlists.rs"
                ));
            }
            if lines < limit {
                return Err(format!(
                    "{path}: production source file shrank to {lines} lines (ratchet ceiling is {limit}); tighten SRC_FILE_LINE_ALLOWLIST in xtask/src/policy/allowlists.rs to (\"{path}\", {lines})"
                ));
            }
        }
    }
    Ok(())
}

pub fn check_src_file_line_allowlist(
    allowlist: &[(&str, usize)],
    max_lines: usize,
    checked_src: &BTreeSet<&str>,
) -> Result<(), String> {
    for &(path, limit) in allowlist {
        if !checked_src.contains(path) {
            return Err(format!(
                "{path}: SRC_FILE_LINE_ALLOWLIST in xtask/src/policy/allowlists.rs names a file that is missing or that the policy does not check; remove the entry"
            ));
        }
        if limit < max_lines {
            return Err(format!(
                "{path}: SRC_FILE_LINE_ALLOWLIST entry ({limit}) is already below {max_lines}; remove the entry"
            ));
        }
    }
    Ok(())
}
