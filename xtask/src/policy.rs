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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::process::Command;

use crate::workspace::Package;

const IO_ONLY: [&str; 10] = [
    "arrow-ipc",
    "cache2",
    "crc32fast",
    "flate2",
    "lz4_flex",
    "opendal",
    "opendal-http-transport-reqwest",
    "roaring",
    "snap",
    "zstd",
];

// Cargo metadata already resolves inherited versions. Inspect the manifest to
// check where they were declared, including platform-specific dependencies.
fn check_inheritance(source: &str) -> Result<(), String> {
    let manifest = source
        .parse::<toml::Table>()
        .map_err(|err| err.to_string())?;
    let targets = manifest
        .get("target")
        .and_then(toml::Value::as_table)
        .into_iter()
        .flat_map(|targets| targets.values().filter_map(toml::Value::as_table));
    for table in std::iter::once(&manifest).chain(targets) {
        for kind in ["dependencies", "dev-dependencies", "build-dependencies"] {
            let Some(deps) = table.get(kind).and_then(toml::Value::as_table) else {
                continue;
            };
            for (name, spec) in deps {
                if spec.get("workspace").and_then(toml::Value::as_bool) != Some(true) {
                    return Err(format!(
                        "declare {name} in [workspace.dependencies] and inherit it in [{kind}] with workspace = true"
                    ));
                }
            }
        }
    }
    Ok(())
}

fn dependencies(package: &Package) -> Result<(), String> {
    let path = &package.manifest_path;
    let source = std::fs::read_to_string(path).map_err(|err| format!("{path}: {err}"))?;
    check_inheritance(&source).map_err(|err| format!("{path}: {err}"))?;
    for dep in &package.dependencies {
        if dep.name == "chrono" {
            return Err(format!(
                "{} must not directly depend on chrono; use jiff or goose_ir temporal helpers instead",
                package.name
            ));
        }
    }

    // Only normal (non-dev, non-build) dependencies define runtime crate boundaries.
    // Cargo reports the package name even for renamed, optional, and target-specific dependencies.
    let normal: BTreeSet<_> = package
        .dependencies
        .iter()
        .filter(|d| d.kind.is_none())
        .map(|d| d.name.as_str())
        .collect();

    let expected: Option<&[&str]> = match package.name.as_str() {
        "goose-format" => Some(&[
            "bytes",
            "crc32fast",
            "exn",
            "goose-function",
            "goose-ir",
            "goose-vector",
            "lz4_flex",
            "rkyv",
            "zstd",
        ]),
        "goose-sample" => Some(&["exn", "goose-ir", "goose-vector", "serde", "serde_json"]),
        "goose-common" => Some(&["hashcrew", "rkyv"]),
        "goose-types" => Some(&["goose-common", "rkyv"]),
        "goose-variant" => Some(&["goose-common", "goose-types", "rkyv", "stacksafe"]),
        "goose-value" => Some(&["goose-common", "goose-types", "goose-variant", "rkyv"]),
        "goose-ir" => Some(&[
            "goose-common",
            "goose-types",
            "goose-value",
            "goose-variant",
            "rkyv",
            "stacksafe",
        ]),
        "goose-vector" => Some(&["goose-ir", "exn", "macroweave", "rkyv"]),
        "goose-function" => Some(&[
            "base64",
            "goose-ir",
            "goose-vector",
            "hashcrew",
            "jiff",
            "exn",
            "macroweave",
            "regex",
            "stacksafe",
        ]),
        "goose-optimizer" => Some(&["goose-function", "goose-ir", "goose-vector", "stacksafe"]),
        "goose-parser" => Some(&["exn", "nom", "nom-rule", "stacksafe"]),
        "goose-sql" => Some(&[
            "goose-function",
            "goose-ir",
            "goose-parser",
            "exn",
            "stacksafe",
        ]),
        "goose-exec" => Some(&[
            "goose-function",
            "goose-ir",
            "goose-vector",
            "crossbeam-deque",
            "datasketches",
            "exn",
            "fastant",
            "parking_lot",
            "rkyv",
            "stacksafe",
        ]),
        "goose-dataframe" => Some(&[
            "goose-exec",
            "goose-function",
            "goose-io",
            "goose-ir",
            "goose-optimizer",
            "goose-sample",
            "goose-sql",
            "goose-vector",
            "exn",
            "parking_lot",
            "tikv-jemallocator",
        ]),
        "goosedb" => Some(&["exn", "goose-dataframe"]),
        "goose-control" => Some(&[
            "asyncband",
            "blake3",
            "goose-dataframe",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-optimizer",
            "goose-sample",
            "goose-sql",
            "goose-vector",
            "bytes",
            "exn",
            "fastant",
            "fastrace",
            "libc",
            "log",
            "parking_lot",
            "serde",
            "serde_json",
            "tokio",
        ]),
        _ => None,
    };
    if let Some(allowed) = expected
        && normal != allowed.iter().copied().collect()
    {
        return Err(format!(
            "{} requires normal direct dependencies {allowed:?}, found {normal:?}",
            package.name
        ));
    }

    if matches!(
        package.name.as_str(),
        "goose-common"
            | "goose-types"
            | "goose-variant"
            | "goose-value"
            | "goose-ir"
            | "goose-vector"
            | "goose-function"
            | "goose-optimizer"
            | "goose-parser"
            | "goose-exec"
    ) {
        for forbidden in [
            "goose-io",
            "goose-format",
            "goose-parquet",
            "goose-sample",
            "tokio",
            "serde",
            "arrow-array",
            "arrow-buffer",
            "arrow-schema",
            "parquet",
        ]
        .into_iter()
        .chain(IO_ONLY)
        {
            if normal.contains(forbidden) {
                return Err(format!(
                    "{} must not have normal dependency on {forbidden}",
                    package.name
                ));
            }
        }
    }

    if package.name == "goose-io" {
        for forbidden in [
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
        ] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-io must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    if package.name == "goose-dataframe" {
        for forbidden in ["goose-control", "goose-cli"] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-dataframe must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    let wall: &[&str] = match package.name.as_str() {
        "goose-control" => &["goose-cli"],
        "goose-format" => &[
            "goose-io",
            "goose-parquet",
            "parquet",
            "arrow-array",
            "arrow-buffer",
            "arrow-ipc",
            "arrow-schema",
            "flatbuffers",
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
            "tokio",
            "opendal",
            "opendal-http-transport-reqwest",
            "cache2",
            "roaring",
            "snap",
            "flate2",
            "reqwest",
            "io-uring",
            "aws-lc-rs",
        ],
        "goose-parquet" => &[
            "goose-io",
            "goose-format",
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
            "tokio",
            "reqwest",
            "io-uring",
            "flatbuffers",
            "iceberg",
            "aws-lc-rs",
        ],
        "goose-cli" => &[
            "goose-format",
            "goose-parquet",
            "arrow-array",
            "arrow-buffer",
            "arrow-ipc",
            "arrow-schema",
            "parquet",
        ],
        _ => &[],
    };
    for forbidden in wall {
        if normal.contains(forbidden) {
            return Err(format!(
                "{} must not have normal dependency on {forbidden}",
                package.name
            ));
        }
    }

    if package.name != "goose-io" {
        for io_only in IO_ONLY {
            if package.name == "goose-format"
                && matches!(io_only, "crc32fast" | "lz4_flex" | "zstd")
            {
                continue;
            }
            if package.name == "goose-parquet" && matches!(io_only, "lz4_flex" | "snap" | "zstd") {
                continue;
            }
            if normal.contains(io_only) {
                return Err(format!("{} uses {io_only} outside goose-io", package.name));
            }
        }
    }

    Ok(())
}

fn check_workspace_manifest() -> Result<(), String> {
    let source =
        std::fs::read_to_string("Cargo.toml").map_err(|err| format!("Cargo.toml: {err}"))?;
    let manifest = source
        .parse::<toml::Table>()
        .map_err(|err| format!("Cargo.toml: {err}"))?;
    if manifest
        .get("workspace")
        .and_then(toml::Value::as_table)
        .and_then(|w| w.get("dependencies"))
        .and_then(toml::Value::as_table)
        .is_some_and(|deps| deps.contains_key("chrono"))
    {
        return Err(
            "Cargo.toml: chrono is forbidden in [workspace.dependencies]; use jiff or goose_ir temporal helpers instead"
                .to_string(),
        );
    }
    Ok(())
}

pub fn check() -> Result<(), String> {
    check_workspace_manifest()?;
    let metadata = crate::workspace::metadata()?;
    for pkg in &metadata.packages {
        dependencies(pkg)?;
    }
    check_repository()?;
    println!("Workspace dependency and source policy checks passed.");
    Ok(())
}

const HOST_BOUNDARIES: &[&str] = &[
    "crates/goose-common/src/global.rs",
    "crates/goose-dataframe/build.rs",
];

/// Sole core source file permitted to use `target_arch`, `target_feature`, and
/// `is_*_feature_detected!` for safe auto-vectorization dispatch. Raw `std::arch` /
/// `core::arch` intrinsics and inline assembly remain forbidden even here.
const SIMD_DISPATCH_BOUNDARY: &str = "crates/goose-common/src/simd.rs";

const NON_BLOCKING_SCAN_CURSORS: &[&str] = &[
    "crates/goose-io/src/goose_db/scan/cursor.rs",
    "crates/goose-io/src/goose_db/scan/cursor/aggregate.rs",
    "crates/goose-io/src/goose_db/scan/cursor/decode.rs",
    "crates/goose-io/src/goose_db/scan/cursor/meta.rs",
    "crates/goose-io/src/parquet_reader/cursor.rs",
    "crates/goose-io/src/parquet_reader/cursor/filter.rs",
    "crates/goose-io/src/parquet_reader/cursor/object_fetch.rs",
    "crates/goose-io/src/parquet_reader/cursor/windows.rs",
    "crates/goose-io/src/range_source.rs",
];

const LIBRARIES: &[&str] = &[
    "goose-common",
    "goose-types",
    "goose-variant",
    "goose-value",
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-parser",
    "goose-sql",
    "goose-format",
    "goose-io",
    "goose-parquet",
    "goose-sample",
    "goose-exec",
    "goose-dataframe",
    "goosedb",
    "goose-control",
];

/// Foundation crates without a `parking_lot` dependency, which keep `std::sync` locks.
const STD_LOCKS: &[&str] = &["goose-common", "goose-ir", "goose-vector"];

/// Core engine and storage crates that must remain CPU-architecture-agnostic so
/// the compiler chooses instruction scheduling and vectorization uniformly.
const PORTABLE_CORE: &[&str] = &[
    "goose-common",
    "goose-types",
    "goose-variant",
    "goose-value",
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-parser",
    "goose-sql",
    "goose-format",
    "goose-io",
    "goose-parquet",
    "goose-sample",
    "goose-exec",
];

#[derive(Clone, Copy)]
struct Token<'a> {
    text: &'a str,
    offset: usize,
}

fn raw_string_end(bytes: &[u8], start: usize) -> Option<usize> {
    let prefix = match bytes.get(start..)? {
        [b'r', ..] => 1,
        [b'b' | b'c', b'r', ..] => 2,
        _ => return None,
    };
    let hashes = bytes[start + prefix..]
        .iter()
        .take_while(|&&byte| byte == b'#')
        .count();
    let quote = start + prefix + hashes;
    if bytes.get(quote) != Some(&b'"') {
        return None;
    }
    let suffix = &bytes[quote + 1..];
    let end = suffix.iter().enumerate().find_map(|(index, &byte)| {
        (byte == b'"'
            && suffix.get(index + 1..index + 1 + hashes) == Some(&bytes[start + prefix..quote]))
        .then_some(quote + index + 2 + hashes)
    });
    Some(end.unwrap_or(bytes.len()))
}

fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut end = start + 1;
    while let Some(&byte) = bytes.get(end) {
        end += 1;
        match byte {
            b'\\' => end = (end + 1).min(bytes.len()),
            byte if byte == quote => break,
            _ => {}
        }
    }
    end
}

fn comment_end(bytes: &[u8], start: usize) -> usize {
    let mut depth = 1;
    let mut index = start + 2;
    while index < bytes.len() && depth > 0 {
        match &bytes[index..] {
            [b'/', b'*', ..] => {
                depth += 1;
                index += 2;
            }
            [b'*', b'/', ..] => {
                depth -= 1;
                index += 2;
            }
            _ => index += 1,
        }
    }
    index
}

fn rust_tokens(source: &str, retain_strings: bool) -> Vec<Token<'_>> {
    let ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii();
    let bytes = source.as_bytes();
    let mut index = 0;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        let start = index;
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
        } else if bytes[index..].starts_with(b"//") {
            index += bytes[index..]
                .iter()
                .position(|&byte| byte == b'\n')
                .unwrap_or(bytes.len() - index);
        } else if bytes[index..].starts_with(b"/*") {
            index = comment_end(bytes, index);
        } else if let Some(end) = raw_string_end(bytes, index) {
            index = end;
            if retain_strings {
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else if byte == b'"' || matches!(&bytes[index..], [b'b' | b'c', b'"', ..]) {
            index = quoted_end(bytes, index + usize::from(byte != b'"'), b'"');
            if retain_strings {
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else if byte == b'\'' || bytes[index..].starts_with(b"b'") {
            let quote = index + usize::from(byte == b'b');
            let first = quote + 1;
            if bytes.get(first) == Some(&b'\\') {
                index = quoted_end(bytes, quote, b'\'');
            } else if let Some(ch) = source[first..].chars().next() {
                let after = first + ch.len_utf8();
                if bytes.get(after) == Some(&b'\'') {
                    index = after + 1;
                }
            }
            if start == index {
                // This is a lifetime or label.
                index += 1;
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else {
            index += 1;
            if ident(byte) {
                while bytes.get(index).is_some_and(|&byte| ident(byte)) {
                    index += 1;
                }
            }
            tokens.push(Token {
                text: &source[start..index],
                offset: start,
            });
        }
    }
    tokens
}

fn starts_with(tokens: &[Token<'_>], expected: &[&str]) -> bool {
    tokens.len() >= expected.len()
        && tokens
            .iter()
            .zip(expected)
            .all(|(token, expected)| token.text == *expected)
}

fn after_pair(tokens: &[Token<'_>], start: usize, open: &str, close: &str) -> usize {
    let mut depth = 0;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        if token.text == open {
            depth += 1;
        } else if token.text == close {
            depth -= 1;
            if depth == 0 {
                return index + 1;
            }
        }
    }
    tokens.len()
}

/// Splits the tokens between a predicate's parentheses at top-level commas.
fn cfg_arguments<'t, 'a>(tokens: &'t [Token<'a>]) -> Vec<&'t [Token<'a>]> {
    let mut arguments = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0;
    for (index, token) in tokens.iter().enumerate() {
        match token.text {
            "(" => depth += 1,
            ")" => depth = depth.saturating_sub(1),
            "," if depth == 0 => {
                arguments.push(&tokens[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    arguments.push(&tokens[start..]);
    arguments.retain(|argument| !argument.is_empty());
    arguments
}

/// Returns whether a `cfg` predicate can hold only when compiling tests.
///
/// `all(..)` is test-only when any argument is; `any(..)` only when every argument is.
/// `any(test, feature = "x")` therefore stays production code, because enabling the
/// feature compiles it into a normal build.
fn cfg_test_only(predicate: &[Token<'_>]) -> bool {
    match predicate {
        [single] => single.text == "test",
        [operator, open, inner @ .., close] if open.text == "(" && close.text == ")" => {
            let arguments = cfg_arguments(inner);
            match operator.text {
                "all" => arguments.iter().any(|argument| cfg_test_only(argument)),
                "any" => {
                    !arguments.is_empty()
                        && arguments.iter().all(|argument| cfg_test_only(argument))
                }
                _ => false,
            }
        }
        _ => false,
    }
}

/// Matches a `#[cfg(..)]` or `#![cfg(..)]` attribute whose predicate is test-only.
/// Returns the attribute's token length and whether it is an inner attribute.
fn test_cfg(tokens: &[Token<'_>]) -> Option<(usize, bool)> {
    let inner = starts_with(tokens, &["#", "!"]);
    let open = 1 + usize::from(inner);
    if !starts_with(tokens, &["#"]) || !starts_with(tokens.get(open..)?, &["[", "cfg", "("]) {
        return None;
    }
    let close = after_pair(tokens, open + 2, "(", ")");
    if tokens.get(close)?.text != "]" {
        return None;
    }
    cfg_test_only(&tokens[open + 3..close - 1]).then_some((close + 1, inner))
}

fn is_async_test_attribute(tokens: &[Token<'_>]) -> bool {
    starts_with(tokens, &["#", "[", "tokio", ":", ":", "test"])
}

/// Returns the index after the arguments of the inert macro invocation at `index`,
/// such as `stringify!(..)`, or `None` when no inert macro starts there.
fn inert_macro_end(tokens: &[Token<'_>], index: usize) -> Option<usize> {
    if !INERT_MACROS.contains(&text_at(tokens, index)) || text_at(tokens, index + 1) != "!" {
        return None;
    }
    let open = text_at(tokens, index + 2);
    let close = match open {
        "(" => ")",
        "[" => "]",
        "{" => "}",
        _ => return None,
    };
    Some(after_pair(tokens, index + 2, open, close))
}

/// Production tokens of `source`: test-only items are removed. The arguments of an
/// inert macro are kept verbatim, so an attribute or item written inside
/// `stringify!(..)` never removes the code around it.
fn production_tokens(source: &str) -> Vec<Token<'_>> {
    let raw = rust_tokens(source, false);
    let mut production = Vec::with_capacity(raw.len());
    let mut blocks = Vec::new();
    let mut index = 0;
    while index < raw.len() {
        if let Some(end) = inert_macro_end(&raw, index) {
            production.extend_from_slice(&raw[index..end]);
            index = end;
            continue;
        }
        let remaining = &raw[index..];
        let cfg = test_cfg(remaining);
        if let Some((_, true)) = cfg {
            let Some((block_start, output_start)) = blocks.pop() else {
                return Vec::new();
            };
            production.truncate(output_start);
            index = after_pair(&raw, block_start, "{", "}");
            continue;
        }
        let attribute_len = if let Some((len, false)) = cfg {
            len
        } else if starts_with(remaining, &["#", "[", "test", "]"]) {
            4
        } else {
            match raw[index].text {
                "{" => blocks.push((index, production.len())),
                "}" => {
                    blocks.pop();
                }
                _ => {}
            }
            production.push(raw[index]);
            index += 1;
            continue;
        };
        index += attribute_len;
        while starts_with(&raw[index..], &["#", "["]) {
            index = after_pair(&raw, index + 1, "[", "]");
        }
        while index < raw.len() {
            match raw[index].text {
                "{" => {
                    index = after_pair(&raw, index, "{", "}");
                    break;
                }
                "(" => index = after_pair(&raw, index, "(", ")"),
                "[" => index = after_pair(&raw, index, "[", "]"),
                ";" => {
                    index += 1;
                    break;
                }
                _ => index += 1,
            }
        }
    }
    production
}

fn has_string_error(tokens: &[Token<'_>]) -> bool {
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
fn names_std_lock(tokens: &[Token<'_>]) -> bool {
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
fn is_forbidden_arch_intrinsics_or_asm(tokens: &[Token<'_>]) -> bool {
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
/// `is_*_feature_detected!`), permitted only inside [`SIMD_DISPATCH_BOUNDARY`].
fn is_arch_feature_dispatch(tokens: &[Token<'_>]) -> bool {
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

fn source_violation(path: &str, source: &str, offset: usize, message: &str) -> String {
    let line = source[..offset]
        .bytes()
        .filter(|&byte| byte == b'\n')
        .count()
        + 1;
    format!("{path}:{line}: {message}")
}

fn check_host_source(path: &str, source: &str) -> Result<(), String> {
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

/// A host service that a simulation runtime cannot replay unless it is read through
/// `GlobalContext`, the cooperative morsel pool, or the simulation runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Unmanaged {
    Clock,
    Entropy,
    Spawn,
}

impl Unmanaged {
    fn describe(self) -> &'static str {
        match self {
            Self::Clock => {
                "unmanaged clock or sleep; read time through GlobalContext::monotonic_ns or schedule a simulation timer"
            }
            Self::Entropy => {
                "unmanaged entropy; draw from GlobalContext::entropy_u64 or a simulation entropy domain"
            }
            Self::Spawn => {
                "unmanaged thread or task spawn; run work on MorselThreadPool or a reviewed host adapter"
            }
        }
    }
}

/// Files that implement a host service for everything else. They read the host
/// directly and are exempt from the unmanaged clock, entropy and spawn checks.
const RUNTIME_ADAPTERS: &[&str] = &[
    "crates/goose-common/src/global.rs",
    "crates/goose-common/src/global/",
    "crates/goose-common/src/runtime/",
];

/// Shipping crates whose production sources must route time, randomness and
/// concurrency through the runtime boundary, plus the simulation harness itself.
const MANAGED_CRATES: &[&str] = &[
    "goose-common",
    "goose-types",
    "goose-variant",
    "goose-value",
    "goose-ir",
    "goose-vector",
    "goose-function",
    "goose-optimizer",
    "goose-parser",
    "goose-sql",
    "goose-format",
    "goose-io",
    "goose-parquet",
    "goose-sample",
    "goose-exec",
    "goose-dataframe",
    "goosedb",
    "goose-control",
    "goose-cli",
];
const MANAGED_HARNESS: &[&str] = &[
    "crates/goose-test-utils/src/dst",
    "crates/goose-test-utils/src/bin/goose-dst.rs",
];

/// Reviewed production call sites that read the host clock, host entropy or spawn
/// host threads directly: `(path, clock, entropy, spawn)`. The ratchet is per file and
/// covers only the sources that `counts_unmanaged` accepts: the production sources
/// under `src/` of the managed crates and the simulation harness, without the runtime
/// adapters and test-only modules. Each count is exact for its file, so a new call site
/// in a counted file fails the policy, and so does a removed one until its entry is
/// lowered or, at zero, deleted. Call sites are found per file by `unmanaged_sites`,
/// which resolves the imports of that file only. Never raise an entry without review.
/// The morsel pool, result workers and storage and network runtimes are the host
/// adapters for spawning; the remaining clock reads time metrics and I/O timeouts.
const UNMANAGED_ALLOWLIST: &[(&str, usize, usize, usize)] = &[
    ("crates/goose-cli/src/client.rs", 5, 0, 1),
    ("crates/goose-cli/src/execution_log.rs", 4, 0, 1),
    ("crates/goose-cli/src/flock/managed.rs", 6, 0, 2),
    ("crates/goose-cli/src/profile/export/heap.rs", 0, 0, 2),
    ("crates/goose-cli/src/profile/memory.rs", 0, 0, 1),
    ("crates/goose-cli/src/profile/recorder.rs", 1, 0, 0),
    ("crates/goose-cli/src/profile/samples.rs", 0, 0, 1),
    ("crates/goose-cli/src/repl/progress.rs", 1, 0, 0),
    ("crates/goose-cli/src/serve.rs", 6, 0, 6),
    ("crates/goose-cli/src/sql.rs", 5, 0, 1),
    ("crates/goose-cli/src/worker.rs", 11, 0, 2),
    ("crates/goose-control/src/cluster.rs", 5, 0, 1),
    ("crates/goose-control/src/execution.rs", 2, 0, 0),
    ("crates/goose-control/src/http_protocol.rs", 1, 0, 0),
    ("crates/goose-control/src/http_server.rs", 3, 0, 1),
    ("crates/goose-control/src/jobs.rs", 3, 0, 2),
    ("crates/goose-control/src/jobs/lease.rs", 1, 0, 1),
    ("crates/goose-control/src/jobs/live.rs", 2, 0, 2),
    ("crates/goose-control/src/lib.rs", 0, 0, 1),
    ("crates/goose-control/src/pgwire.rs", 0, 0, 1),
    ("crates/goose-control/src/pool.rs", 3, 0, 0),
    ("crates/goose-control/src/worker_channel.rs", 4, 0, 3),
    ("crates/goose-dataframe/src/context/optimize.rs", 0, 0, 1),
    ("crates/goose-dataframe/src/stream.rs", 0, 0, 1),
    ("crates/goose-exec/src/distributed/cluster.rs", 1, 1, 1),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator.rs",
        5,
        0,
        2,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/dispatch.rs",
        4,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/local.rs",
        2,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/overlap.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/coordinator/rpc.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/exchange_stream/committed.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/stage_dag/scheduler.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/stage_recovery.rs",
        1,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/cluster/worker/stage_exec.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/distributed/job_registry.rs", 0, 0, 1),
    ("crates/goose-exec/src/distributed/slots.rs", 9, 0, 0),
    (
        "crates/goose-exec/src/distributed/stage_sessions.rs",
        0,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/transport/client.rs",
        5,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/transport/framing.rs",
        8,
        0,
        1,
    ),
    (
        "crates/goose-exec/src/distributed/transport/listener.rs",
        3,
        0,
        2,
    ),
    (
        "crates/goose-exec/src/distributed/transport/reactor.rs",
        6,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/distributed/transport/tunnel.rs",
        3,
        0,
        0,
    ),
    ("crates/goose-exec/src/engine/context.rs", 1, 0, 0),
    (
        "crates/goose-exec/src/engine/grouping/dictionary.rs",
        4,
        0,
        0,
    ),
    ("crates/goose-exec/src/engine/grouping/execute.rs", 1, 0, 0),
    ("crates/goose-exec/src/engine/grouping/partial.rs", 1, 0, 0),
    (
        "crates/goose-exec/src/engine/grouping/unique_bypass.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/engine/pipeline/driver_source.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/engine/pipeline/scheduling.rs",
        0,
        0,
        2,
    ),
    ("crates/goose-exec/src/engine/pipeline/sink.rs", 1, 0, 0),
    ("crates/goose-exec/src/engine/pipeline/stage.rs", 2, 0, 0),
    ("crates/goose-exec/src/engine/pipeline/union.rs", 1, 0, 0),
    ("crates/goose-exec/src/engine/result_worker.rs", 0, 0, 1),
    ("crates/goose-exec/src/engine/steps.rs", 6, 0, 0),
    ("crates/goose-exec/src/flow.rs", 1, 0, 1),
    (
        "crates/goose-exec/src/operators/copartition_join/emit.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/operators/expand.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/filter.rs", 1, 0, 0),
    (
        "crates/goose-exec/src/operators/hash_agg/exec/finalize.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_agg/exec/ingest.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/operators/hash_agg/spill.rs", 3, 0, 0),
    (
        "crates/goose-exec/src/operators/hash_join/build.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_join/build/rf.rs",
        2,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_join/probe.rs",
        2,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_join/spill/partition.rs",
        1,
        0,
        0,
    ),
    (
        "crates/goose-exec/src/operators/hash_join/spill/writers.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/operators/limit.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/not_in.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/project.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/sort/heap_topn.rs", 1, 0, 0),
    (
        "crates/goose-exec/src/operators/sort/kway_merge.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-exec/src/operators/sort/merge.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/unnest.rs", 1, 0, 0),
    ("crates/goose-exec/src/operators/witness.rs", 2, 0, 0),
    ("crates/goose-exec/src/pool.rs", 10, 0, 1),
    ("crates/goose-exec/src/pool/credit.rs", 1, 0, 2),
    ("crates/goose-format/src/stripe.rs", 0, 0, 2),
    ("crates/goose-io/src/adaptive_encoder.rs", 1, 0, 0),
    ("crates/goose-io/src/auth.rs", 1, 0, 0),
    ("crates/goose-io/src/caching.rs", 1, 0, 0),
    ("crates/goose-io/src/caching/refill.rs", 4, 0, 0),
    ("crates/goose-io/src/global.rs", 2, 0, 1),
    ("crates/goose-io/src/goose_db/scan/cursor.rs", 1, 0, 0),
    ("crates/goose-io/src/iceberg/compact/commit.rs", 3, 0, 0),
    ("crates/goose-io/src/iceberg/compact/execute.rs", 2, 0, 0),
    (
        "crates/goose-io/src/iceberg/compact/maintenance.rs",
        3,
        0,
        0,
    ),
    ("crates/goose-io/src/iceberg/rest_client.rs", 2, 0, 0),
    ("crates/goose-io/src/object_store.rs", 2, 0, 3),
    ("crates/goose-io/src/object_store/local.rs", 2, 0, 0),
    ("crates/goose-io/src/object_store/meta_pipeline.rs", 0, 0, 2),
    ("crates/goose-io/src/object_store/sim.rs", 7, 0, 0),
    ("crates/goose-io/src/object_store/wire_reads.rs", 1, 0, 0),
    ("crates/goose-io/src/opendal_store.rs", 7, 0, 1),
    ("crates/goose-io/src/opendal_store/s3_ops.rs", 2, 0, 0),
    ("crates/goose-io/src/opendal_store/transport.rs", 8, 0, 0),
    (
        "crates/goose-io/src/parquet_reader/cursor/filter.rs",
        1,
        0,
        0,
    ),
    ("crates/goose-io/src/parquet_reader/metadata.rs", 0, 0, 2),
    ("crates/goose-io/src/shuffle_store.rs", 4, 0, 1),
    ("crates/goose-io/src/sink/lock.rs", 2, 0, 0),
];

/// Path rules `(kind, scope, names)`: a path names an unmanaged service when the
/// segments of `scope` are followed directly by one of `names`, as in `thread::spawn`,
/// `Instant::now` or `tokio::time::sleep`.
const UNMANAGED_PATHS: &[(Unmanaged, &[&str], &[&str])] = &[
    (Unmanaged::Clock, &["Instant"], &["now"]),
    (Unmanaged::Clock, &["SystemTime"], &["now"]),
    (Unmanaged::Clock, &["thread"], &["sleep", "park_timeout"]),
    (
        Unmanaged::Clock,
        &["tokio", "time"],
        &[
            "sleep",
            "sleep_until",
            "timeout",
            "timeout_at",
            "interval",
            "interval_at",
        ],
    ),
    (Unmanaged::Entropy, &["RandomState"], &["new", "default"]),
    (
        Unmanaged::Entropy,
        &["rand"],
        &["rng", "random", "thread_rng"],
    ),
    (
        Unmanaged::Spawn,
        &["thread"],
        &["spawn", "Builder", "scope"],
    ),
    (Unmanaged::Spawn, &["tokio"], &["spawn"]),
    (
        Unmanaged::Spawn,
        &["task"],
        &["spawn", "spawn_blocking", "spawn_local"],
    ),
];

/// Names that read the host clock or host entropy wherever they appear in a path.
const UNMANAGED_NAMES: &[(Unmanaged, &[&str])] = &[
    (Unmanaged::Clock, &["park_timeout", "sleep_until"]),
    (Unmanaged::Entropy, &["thread_rng", "getrandom", "OsRng"]),
];

/// Methods that spawn a thread or task on their receiver: a runtime handle, a thread
/// builder or a scope.
const UNMANAGED_METHODS: &[&str] = &["spawn", "spawn_scoped", "spawn_blocking", "spawn_local"];

/// Built-in macros that expand their arguments to text, configuration or file contents
/// at compile time, so a path written inside them never runs.
const INERT_MACROS: &[&str] = &[
    "cfg",
    "compile_error",
    "concat",
    "concat_bytes",
    "env",
    "include_bytes",
    "include_str",
    "option_env",
    "stringify",
];

/// Names that the `use` declarations of a file bring into scope: `(local name, import
/// path)` bindings and the paths of glob imports. Every binding applies to the whole
/// file, whatever block or module declares it. Imports resolve within the file only: a
/// name re-exported by another module of the crate is not followed.
#[derive(Default)]
struct Imports<'a> {
    names: Vec<(&'a str, Vec<&'a str>)>,
    globs: Vec<Vec<&'a str>>,
}

impl<'a> Imports<'a> {
    /// Collects the bindings of every `use` item in `tokens`. A `use` written inside an
    /// inert macro such as `stringify!` binds nothing.
    fn collect(tokens: &[Token<'a>]) -> Self {
        let mut imports = Self::default();
        let mut index = 0;
        while let Some(token) = tokens.get(index) {
            if let Some(end) = inert_macro_end(tokens, index) {
                index = end;
                continue;
            }
            if token.text == "use"
                && let Some(end) = use_item_end(tokens, index)
            {
                imports.tree(&tokens[index + 1..end], 0, Vec::new());
                index = end + 1;
                continue;
            }
            index += 1;
        }
        imports
    }

    /// Records the bindings of the use tree at `tokens[index..]` under `path` and
    /// returns the index after the tree.
    fn tree(&mut self, tokens: &[Token<'a>], mut index: usize, mut path: Vec<&'a str>) -> usize {
        while let Some(token) = tokens.get(index) {
            match token.text {
                ":" => index += 1,
                "*" => {
                    self.globs.push(path);
                    return index + 1;
                }
                "{" => {
                    index += 1;
                    while let Some(token) = tokens.get(index) {
                        match token.text {
                            "}" => return index + 1,
                            "," => index += 1,
                            _ => {
                                let next = self.tree(tokens, index, path.clone());
                                if next == index {
                                    return tokens.len();
                                }
                                index = next;
                            }
                        }
                    }
                    return index;
                }
                _ if is_word(token) => {
                    // `self` in a group binds the path that leads to the group.
                    if token.text != "self" || path.is_empty() {
                        path.push(token.text);
                    }
                    index += 1;
                    if text_at(tokens, index) == ":" {
                        continue;
                    }
                    let mut name = path.last().copied();
                    if text_at(tokens, index) == "as" {
                        name = tokens.get(index + 1).map(|token| token.text);
                        index += 2;
                    }
                    if let Some(name) = name.filter(|name| *name != "_") {
                        self.names.push((name, path));
                    }
                    return index;
                }
                _ => return index,
            }
        }
        index
    }

    /// Full paths that `path` may stand for.
    ///
    /// The first segment resolves through every binding of that name, hop by hop, so
    /// after `use std::thread as a; use a as b;` the path `b::spawn` stands for
    /// `std::thread::spawn`. A leading `self` is dropped before each hop, and a binding
    /// never resolves the first segment of its own import path, as in `use log::log;`. A
    /// first segment that no binding names resolves once through each glob import, and
    /// the joined path resolves on. A chain without a cycle uses each binding at most
    /// once, so the walk stops after one hop more than there are bindings and a cycle
    /// such as `use a as b; use b as a;` ends there without a full path.
    fn expand(&self, path: &[&'a str]) -> Vec<Vec<&'a str>> {
        let mut seen = BTreeSet::from([path.to_vec()]);
        // `(path, whether a glob import may still resolve it, binding that produced it)`.
        let mut frontier = vec![(path.to_vec(), true, None)];
        let mut expanded = Vec::new();
        for _ in 0..=self.names.len() + 1 {
            let mut next = Vec::new();
            for (mut path, glob, via) in frontier {
                if path.len() > 1 && path[0] == "self" {
                    path.remove(0);
                }
                let before = next.len();
                for (binding, (name, full)) in self.names.iter().enumerate() {
                    if *name == path[0] && via != Some(binding) {
                        next.push(([full.as_slice(), &path[1..]].concat(), glob, Some(binding)));
                    }
                }
                if next.len() > before {
                    continue;
                }
                if glob {
                    for prefix in &self.globs {
                        next.push(([prefix.as_slice(), &path].concat(), false, None));
                    }
                }
                expanded.push(path);
            }
            next.retain(|(path, ..)| seen.insert(path.clone()));
            if next.is_empty() {
                break;
            }
            frontier = next;
        }
        expanded
    }
}

fn is_word(token: &Token<'_>) -> bool {
    token
        .text
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii())
}

fn text_at<'a>(tokens: &[Token<'a>], index: usize) -> &'a str {
    tokens.get(index).map_or("", |token| token.text)
}

/// Returns the index of the `;` that ends the `use` item at `start`, or `None` when the
/// keyword does not start an import, as in a `use<..>` capture bound.
fn use_item_end(tokens: &[Token<'_>], start: usize) -> Option<usize> {
    let next = tokens.get(start + 1)?;
    if !is_word(next) && !matches!(next.text, ":" | "{" | "*") {
        return None;
    }
    let mut depth = 0_usize;
    for (index, token) in tokens.iter().enumerate().skip(start + 1) {
        match token.text {
            "{" => depth += 1,
            "}" => depth = depth.checked_sub(1)?,
            ";" if depth == 0 => return Some(index),
            _ => {}
        }
    }
    None
}

/// Classifies a full path by the unmanaged path rules and names.
fn unmanaged_path(path: &[&str]) -> Option<Unmanaged> {
    let rule = UNMANAGED_PATHS.iter().find(|(_, scope, names)| {
        path.windows(scope.len() + 1)
            .any(|window| window[..scope.len()] == **scope && names.contains(&window[scope.len()]))
    });
    let name = || {
        UNMANAGED_NAMES
            .iter()
            .find(|(_, names)| path.iter().any(|segment| names.contains(segment)))
            .map(|&(kind, _)| kind)
    };
    rule.map(|&(kind, ..)| kind).or_else(name)
}

/// Returns the index after the generic argument list whose `<` is at `open`, or `None`
/// when the list does not close before its expression does. The tokenizer splits `->`
/// and `>>` into single characters, so a `>` after `-` is an arrow and `>>` closes two
/// lists.
fn after_generics(tokens: &[Token<'_>], open: usize) -> Option<usize> {
    let mut depth = 0_usize;
    let mut index = open;
    while let Some(token) = tokens.get(index) {
        index = match token.text {
            "<" => {
                depth += 1;
                index + 1
            }
            ">" if tokens[index - 1].text != "-" => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(index + 1);
                }
                index + 1
            }
            "(" => after_pair(tokens, index, "(", ")"),
            "[" => after_pair(tokens, index, "[", "]"),
            "{" => after_pair(tokens, index, "{", "}"),
            ")" | "]" | "}" | ";" => return None,
            _ => index + 1,
        };
    }
    None
}

/// Returns the index of the `(` that calls the path or method ending before `end`,
/// directly or after a turbofish as in `spawn::<F, T>(f)`. A path that continues after
/// its turbofish, as in `Vec::<u8>::new()`, is not a call of the segments before it.
fn call_open(tokens: &[Token<'_>], end: usize) -> Option<usize> {
    let open = if starts_with(tokens.get(end..)?, &[":", ":", "<"]) {
        after_generics(tokens, end + 2)?
    } else {
        end
    };
    (text_at(tokens, open) == "(").then_some(open)
}

/// Marks the method calls chained onto the expression that ends before `index`, so
/// `thread::Builder::new().name(..).spawn(..)` counts once.
fn mark_chain(tokens: &[Token<'_>], mut index: usize, chained: &mut BTreeSet<usize>) {
    while let Some(token) = tokens.get(index) {
        index = match token.text {
            "(" => after_pair(tokens, index, "(", ")"),
            "[" => after_pair(tokens, index, "[", "]"),
            "?" => index + 1,
            "." if tokens.get(index + 1).is_some_and(is_word) => {
                chained.insert(index);
                call_open(tokens, index + 2).unwrap_or(index + 2)
            }
            _ => return,
        };
    }
}

/// Finds the unmanaged call sites in production tokens as `(offset, kind)` in source
/// order.
///
/// A path counts once however many rules it matches, and a method chain counts once
/// for the path or method that starts it. The first segment of a path resolves through
/// the `use` declarations of the same file (see `Imports::expand`), so a renamed,
/// re-aliased, grouped or glob import counts where it is used; a single imported name
/// counts only where it is called, directly or through a turbofish. Paths in `use`
/// items, attributes and inert macros such as `stringify!` do not count.
fn unmanaged_sites(tokens: &[Token<'_>]) -> Vec<(usize, Unmanaged)> {
    let imports = Imports::collect(tokens);
    let mut chained = BTreeSet::new();
    let mut sites = Vec::new();
    let mut index = 0;
    while let Some(token) = tokens.get(index) {
        if token.text == "#" {
            let open = index + 1 + usize::from(text_at(tokens, index + 1) == "!");
            if text_at(tokens, open) == "[" {
                index = after_pair(tokens, open, "[", "]");
                continue;
            }
        }
        if let Some(end) = inert_macro_end(tokens, index) {
            index = end;
            continue;
        }
        if token.text == "use"
            && let Some(end) = use_item_end(tokens, index)
        {
            index = end + 1;
            continue;
        }
        if token.text == "." && tokens.get(index + 1).is_some_and(is_word) {
            let method = tokens[index + 1];
            let call = call_open(tokens, index + 2);
            let kind = if UNMANAGED_METHODS.contains(&method.text) && call.is_some() {
                Some(Unmanaged::Spawn)
            } else {
                unmanaged_path(&[method.text])
            };
            if let Some(kind) = kind
                && !chained.contains(&index)
            {
                sites.push((method.offset, kind));
                mark_chain(tokens, call.unwrap_or(index + 2), &mut chained);
            }
            index += 2;
            continue;
        }
        // A path after `::` is rooted, so the imports of the file do not apply to it.
        let start = if is_word(token) {
            index
        } else if token.text == ":"
            && text_at(tokens, index + 1) == ":"
            && tokens.get(index + 2).is_some_and(is_word)
        {
            index + 2
        } else {
            index += 1;
            continue;
        };
        let mut path = vec![tokens[start].text];
        let mut end = start + 1;
        while text_at(tokens, end) == ":"
            && text_at(tokens, end + 1) == ":"
            && tokens.get(end + 2).is_some_and(is_word)
        {
            path.push(tokens[end + 2].text);
            end += 3;
        }
        // The path stops before a turbofish. The generic arguments are scanned like any
        // other types, and the segments after them start a path that the imports of the
        // file do not resolve.
        let call = call_open(tokens, end).filter(|_| {
            start
                .checked_sub(1)
                .is_none_or(|prev| tokens[prev].text != "fn")
        });
        let kind = unmanaged_path(&path).or_else(|| {
            if start != index || (path.len() == 1 && call.is_none()) {
                return None;
            }
            imports
                .expand(&path)
                .iter()
                .find_map(|full| unmanaged_path(full))
        });
        if let Some(kind) = kind {
            sites.push((tokens[start].offset, kind));
            mark_chain(tokens, call.unwrap_or(end), &mut chained);
        }
        index = end;
    }
    sites
}

/// Whether the policy counts unmanaged call sites in `path`: a production source of a
/// managed crate or of the simulation harness, outside the runtime adapters.
fn counts_unmanaged(path: &str, test_only: bool) -> bool {
    let mut parts = path.split('/');
    let (Some("crates"), Some(package), Some("src")) = (parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    !test_only
        && (MANAGED_CRATES.contains(&package)
            || MANAGED_HARNESS
                .iter()
                .any(|prefix| path.starts_with(prefix)))
        && !RUNTIME_ADAPTERS.iter().any(|adapter| {
            path == *adapter || (adapter.ends_with('/') && path.starts_with(adapter))
        })
}

/// Rejects a counted production source whose unmanaged clock, entropy or spawn call
/// sites differ from its reviewed allowance in `UNMANAGED_ALLOWLIST`, or from zero
/// without an entry. A new site fails where it appears; a removed site fails until the
/// allowance is lowered to match.
fn check_unmanaged(path: &str, source: &str, tokens: &[Token<'_>]) -> Result<(), String> {
    let allowed = UNMANAGED_ALLOWLIST
        .iter()
        .find(|(entry, ..)| *entry == path)
        .map_or([0; 3], |&(_, clock, entropy, spawn)| {
            [clock, entropy, spawn]
        });
    let mut found = [0_usize; 3];
    for (offset, kind) in unmanaged_sites(tokens) {
        let slot = kind as usize;
        found[slot] += 1;
        if found[slot] > allowed[slot] {
            return Err(source_violation(
                path,
                source,
                offset,
                &format!(
                    "{} ({} reviewed in this file; see UNMANAGED_ALLOWLIST in xtask/src/policy.rs)",
                    kind.describe(),
                    allowed[slot]
                ),
            ));
        }
    }
    if found == allowed {
        return Ok(());
    }
    let [clock, entropy, spawn] = found;
    let fix = if found == [0; 3] {
        "remove the entry".to_owned()
    } else {
        format!("lower the entry to (\"{path}\", {clock}, {entropy}, {spawn})")
    };
    Err(format!(
        "{path}: {clock} clock, {entropy} entropy and {spawn} spawn call sites remain, fewer than the {allowed:?} reviewed in UNMANAGED_ALLOWLIST in xtask/src/policy.rs; {fix}"
    ))
}

/// Rejects an allowlist entry that names no counted production source or reviews no
/// call site, so a deleted, renamed or test-only file cannot keep an allowance.
fn check_unmanaged_allowlist(
    allowlist: &[(&str, usize, usize, usize)],
    counted: &BTreeSet<&str>,
) -> Result<(), String> {
    for &(path, clock, entropy, spawn) in allowlist {
        if !counted.contains(path) {
            return Err(format!(
                "{path}: UNMANAGED_ALLOWLIST in xtask/src/policy.rs names a file that is missing or whose call sites the policy does not count; remove the entry"
            ));
        }
        if clock + entropy + spawn == 0 {
            return Err(format!(
                "{path}: UNMANAGED_ALLOWLIST in xtask/src/policy.rs reviews no call site; remove the entry"
            ));
        }
    }
    Ok(())
}

/// Reviewed call sites per file, `(path, count)`, that may only decrease. Each count is
/// exact: a new site fails where it appears, and a removed site fails until its entry is
/// lowered or deleted.
struct Ratchet<'a> {
    name: &'a str,
    allowlist: &'a [(&'a str, usize)],
    /// The counted calls, as in "3 {calls} call sites remain".
    calls: &'a str,
    /// What to do instead of adding a call.
    rule: &'a str,
}

impl Ratchet<'_> {
    /// Compares the `sites` found in `path`, in source order, with its allowance.
    fn check_sites(&self, path: &str, source: &str, sites: &[usize]) -> Result<(), String> {
        let Self {
            name, calls, rule, ..
        } = self;
        let allowed = self
            .allowlist
            .iter()
            .find(|(entry, _)| *entry == path)
            .map_or(0, |&(_, count)| count);
        if let Some(&offset) = sites.get(allowed) {
            return Err(source_violation(
                path,
                source,
                offset,
                &format!(
                    "{rule} ({allowed} reviewed in this file; see {name} in xtask/src/policy.rs)"
                ),
            ));
        }
        let found = sites.len();
        if found == allowed {
            return Ok(());
        }
        let fix = if found == 0 {
            "remove the entry".to_owned()
        } else {
            format!("lower the entry to (\"{path}\", {found})")
        };
        Err(format!(
            "{path}: {found} {calls} call sites remain, fewer than the {allowed} reviewed in {name} in xtask/src/policy.rs; {fix}"
        ))
    }

    /// Rejects entries that name a file outside `checked` or review no call site.
    fn check_entries(&self, checked: &BTreeSet<&str>) -> Result<(), String> {
        let name = self.name;
        for &(path, count) in self.allowlist {
            if !checked.contains(path) {
                return Err(format!(
                    "{path}: {name} in xtask/src/policy.rs names a file that is missing or that the policy does not check; remove the entry"
                ));
            }
            if count == 0 {
                return Err(format!(
                    "{path}: {name} in xtask/src/policy.rs reviews no call site; remove the entry"
                ));
            }
        }
        Ok(())
    }
}

/// Call sites in `crates/*/src/**/*.rs` that may silently discard a
/// reservation or spill I/O result. This stays empty: release bytes
/// with `clear()` or `shrink(...)`, and handle or propagate a refused growth.
const DISCARDED_RESERVATION_ALLOWLIST: &[(&str, usize)] = &[];

const DISCARDED_RESERVATIONS: Ratchet<'_> = Ratchet {
    name: "DISCARDED_RESERVATION_ALLOWLIST",
    allowlist: DISCARDED_RESERVATION_ALLOWLIST,
    calls: "discarded reservation or spill I/O results",
    rule: "do not silently discard MemoryReservation::try_grow/try_resize or spill I/O results (via `let _ =`, bare `.ok();`, `.unwrap_or(())`/`.unwrap_or_default()`, or `drop(...)`); propagate with `?`, branch explicitly on admission failure (e.g. spill, `.unwrap_or_else(|e| ...)`, or `.ok()?` in an `Option`-returning helper), or use `shrink(...)`/`clear()` when releasing bytes",
};

// SpillRuntime and SpillFileReader/Writer results require the same handling.
fn requires_result_handling(name: &str) -> bool {
    matches!(
        name,
        "try_grow"
            | "try_resize"
            | "create_spill_file"
            | "write_batch"
            | "write_streaming_batch"
            | "write_wire_chunk"
            | "read_batch"
            | "read_wire_chunk"
            | "read_wire_chunks"
    )
}

/// Matches `let _ = ...`, `let (_) = ...`, or `let _: Type = ...` starting at `let`,
/// returning the token index right after `=`.
fn let_wildcard_rhs_start(tokens: &[Token<'_>], start: usize) -> Option<usize> {
    if text_at(tokens, start) != "let" {
        return None;
    }
    let mut i = start + 1;
    let mut parens = 0_usize;
    while text_at(tokens, i) == "(" {
        parens += 1;
        i += 1;
    }
    if text_at(tokens, i) != "_" {
        return None;
    }
    i += 1;
    while parens > 0 {
        if text_at(tokens, i) != ")" {
            return None;
        }
        parens -= 1;
        i += 1;
    }
    if text_at(tokens, i) == ":" {
        i += 1;
        let mut angle = 0_usize;
        while let Some(token) = tokens.get(i) {
            match token.text {
                "=" if angle == 0 => break,
                "<" => {
                    angle += 1;
                    i += 1;
                }
                ">" if i > 0 && tokens[i - 1].text != "-" => {
                    angle = angle.saturating_sub(1);
                    i += 1;
                }
                "(" => i = after_pair(tokens, i, "(", ")"),
                "[" => i = after_pair(tokens, i, "[", "]"),
                "{" => i = after_pair(tokens, i, "{", "}"),
                ";" => return None,
                _ => i += 1,
            }
        }
    }
    (text_at(tokens, i) == "=").then_some(i + 1)
}

/// Returns the index of the statement-terminating `;` at delimiter depth 0 starting at
/// `start`, or the enclosing closing delimiter / end of stream.
fn statement_end(tokens: &[Token<'_>], start: usize) -> usize {
    let mut i = start;
    while let Some(token) = tokens.get(i) {
        match token.text {
            ";" | "}" | ")" | "]" => return i,
            "(" => i = after_pair(tokens, i, "(", ")"),
            "[" => i = after_pair(tokens, i, "[", "]"),
            "{" => i = after_pair(tokens, i, "{", "}"),
            _ => i += 1,
        }
    }
    tokens.len()
}

/// Walks the postfix chain after a `.try_grow(...)` / `.try_resize(...)` call ending at
/// `after_call` and returns whether admission failure is explicitly propagated or
/// handled (`?`, `.unwrap()`, `.expect(...)`, `.or_else(...)`, or `.unwrap_or_else(...)`),
/// even after intermediate adapters such as `.map_err(...)`, `.inspect_err(...)`, or
/// `.ok()`.
fn call_handles_reservation_error(tokens: &[Token<'_>], after_call: usize) -> bool {
    let mut i = after_call;
    while let Some(token) = tokens.get(i) {
        if token.text == "?" {
            return true;
        }
        if token.text != "." {
            return false;
        }
        let Some(method) = tokens.get(i + 1) else {
            return false;
        };
        if method.text == "await" {
            i += 2;
            continue;
        }
        let Some(open) = call_open(tokens, i + 2) else {
            return false;
        };
        let after_method = after_pair(tokens, open, "(", ")");
        if matches!(
            method.text,
            "unwrap" | "expect" | "or_else" | "unwrap_or_else"
        ) {
            return true;
        }
        if matches!(method.text, "unwrap_or" | "unwrap_or_default") {
            return false;
        }
        i = after_method;
    }
    false
}

/// Returns whether a `.try_grow(...)` / `.try_resize(...)` call ending at `after_call`
/// silently drops its unit result via a bare statement-ending `.ok();`, `.unwrap_or(())`,
/// or `.unwrap_or_default()` (including after `.map_err(...)` / `.inspect_err(...)` /
/// `.ok()`).
fn call_chain_silently_discards_unit(tokens: &[Token<'_>], after_call: usize) -> bool {
    let mut i = after_call;
    let mut still_unit_result = true;
    while let Some(token) = tokens.get(i) {
        if token.text == "?" {
            return false;
        }
        if token.text != "." {
            return false;
        }
        let Some(method) = tokens.get(i + 1) else {
            return false;
        };
        if method.text == "await" {
            i += 2;
            continue;
        }
        let Some(open) = call_open(tokens, i + 2) else {
            return false;
        };
        let after_method = after_pair(tokens, open, "(", ")");
        match method.text {
            "ok" if after_method == open + 2 => {
                if text_at(tokens, after_method) == ";" {
                    return true;
                }
                i = after_method;
            }
            "unwrap_or_default" if still_unit_result && after_method == open + 2 => {
                return true;
            }
            "unwrap_or" if still_unit_result => {
                return true;
            }
            "map_err" | "inspect_err" | "inspect" => {
                i = after_method;
            }
            "unwrap" | "expect" | "or_else" | "unwrap_or_else" => {
                return false;
            }
            _ => {
                still_unit_result = false;
                i = after_method;
            }
        }
    }
    false
}

/// Returns the tail expression of a block body (tokens inside `{ ... }`), after the
/// last top-level statement separator (`;` or the closing `}` of a block-terminated
/// statement such as `if ... { ... }`).
fn block_tail_expr<'t, 'a>(inner: &'t [Token<'a>]) -> &'t [Token<'a>] {
    let mut tail_start = 0;
    let mut i = 0;
    while i < inner.len() {
        match inner[i].text {
            ";" => {
                tail_start = i + 1;
                i += 1;
            }
            "(" => i = after_pair(inner, i, "(", ")"),
            "[" => i = after_pair(inner, i, "[", "]"),
            "{" => {
                let after = after_pair(inner, i, "{", "}");
                // A block followed by another expression/statement (not `else`, `.`,
                // `?`, `;`, `,`, or a binary operator) ends a statement without `;`.
                if after < inner.len()
                    && !matches!(
                        inner[after].text,
                        "else"
                            | "."
                            | "?"
                            | ";"
                            | ","
                            | "+"
                            | "-"
                            | "*"
                            | "/"
                            | "%"
                            | "&"
                            | "|"
                            | "^"
                            | "="
                            | "!"
                            | "<"
                            | ">"
                            | ":"
                            | "as"
                    )
                {
                    tail_start = after;
                }
                i = after;
            }
            _ => i += 1,
        }
    }
    &inner[tail_start..]
}

/// Finds non-propagated `.try_grow(...)` / `.try_resize(...)` calls inside an expression
/// whose value is discarded (`let _ = <expr>;` or `drop(<expr>)`).
fn discarded_expr_reservation_offsets(mut expr: &[Token<'_>]) -> Vec<usize> {
    loop {
        if expr.len() >= 2 && expr[0].text == "(" && after_pair(expr, 0, "(", ")") == expr.len() {
            expr = &expr[1..expr.len() - 1];
            continue;
        }
        if expr.len() >= 2 && expr[0].text == "{" && after_pair(expr, 0, "{", "}") == expr.len() {
            expr = block_tail_expr(&expr[1..expr.len() - 1]);
            continue;
        }
        break;
    }

    if expr.is_empty() {
        return Vec::new();
    }

    // `if <cond> { <then> } [else if ... | else { <else> }]`: the condition is
    // evaluated and branched on (not discarded), while each branch tail flows into `_`.
    if expr[0].text == "if" {
        let mut offsets = Vec::new();
        let mut i = 1;
        while i < expr.len() {
            // Skip condition tokens up to the branch `{`.
            while i < expr.len() && expr[i].text != "{" {
                match expr[i].text {
                    "(" => i = after_pair(expr, i, "(", ")"),
                    "[" => i = after_pair(expr, i, "[", "]"),
                    _ => i += 1,
                }
            }
            if i >= expr.len() {
                break;
            }
            let after_branch = after_pair(expr, i, "{", "}");
            offsets.extend(discarded_expr_reservation_offsets(&expr[i..after_branch]));
            i = after_branch;
            if text_at(expr, i) != "else" {
                break;
            }
            i += 1;
            if text_at(expr, i) == "if" {
                i += 1;
                continue;
            }
            if text_at(expr, i) == "{" {
                let after_else = after_pair(expr, i, "{", "}");
                offsets.extend(discarded_expr_reservation_offsets(&expr[i..after_else]));
            }
            break;
        }
        return offsets;
    }

    // `match <scrutinee> { ... }`, `while <cond> { ... }`, `for ... in <iter> { ... }`,
    // `loop { ... }`: header expressions are consumed by control flow, not discarded.
    if matches!(expr[0].text, "match" | "while" | "for" | "loop") {
        return Vec::new();
    }

    // Closure literals (`|...| ...` or `move |...| ...`) produce a closure value rather
    // than discarding an immediate reservation result; any `let _ =` or `.ok();` inside
    // the closure body is still checked independently by the outer scan.
    if expr[0].text == "|" || starts_with(expr, &["move", "|"]) {
        return Vec::new();
    }

    let mut offsets = Vec::new();
    let mut i = 0;
    while i < expr.len() {
        if let Some(end) = inert_macro_end(expr, i) {
            i = end;
            continue;
        }
        match expr[i].text {
            "{" => {
                i = after_pair(expr, i, "{", "}");
                continue;
            }
            "(" => {
                // Skip function/method argument lists (e.g. `arbiter.retry(|| r.try_resize(n))`
                // or `foo(r.try_grow(n))`) so calls passed to another function or closure are
                // not misclassified as discarded by the enclosing `let _ =` / `drop(...)`.
                i = after_pair(expr, i, "(", ")");
                continue;
            }
            "[" => {
                i = after_pair(expr, i, "[", "]");
                continue;
            }
            _ => {}
        }
        if expr[i].text == "."
            && expr
                .get(i + 1)
                .is_some_and(|token| requires_result_handling(token.text))
            && let Some(open) = call_open(expr, i + 2)
        {
            let after_call = after_pair(expr, open, "(", ")");
            if !call_handles_reservation_error(expr, after_call) {
                offsets.push(expr[i + 1].offset);
            }
            i = after_call;
            continue;
        }
        i += 1;
    }
    offsets
}

/// Finds production call sites in `tokens` that silently discard a
/// reservation or spill I/O result via `let _ = ...`, bare
/// statement-ending `.ok();`, `.unwrap_or(())` / `.unwrap_or_default()`, or `drop(...)`,
/// returning byte offsets in source order.
fn discarded_reservation_sites(tokens: &[Token<'_>]) -> Vec<usize> {
    let mut seen = BTreeSet::new();
    let mut sites = Vec::new();
    let mut index = 0;
    while let Some(token) = tokens.get(index) {
        if token.text == "#" {
            let open = index + 1 + usize::from(text_at(tokens, index + 1) == "!");
            if text_at(tokens, open) == "[" {
                index = after_pair(tokens, open, "[", "]");
                continue;
            }
        }
        if let Some(end) = inert_macro_end(tokens, index) {
            index = end;
            continue;
        }
        if token.text == "use"
            && let Some(end) = use_item_end(tokens, index)
        {
            index = end + 1;
            continue;
        }
        if let Some(rhs_start) = let_wildcard_rhs_start(tokens, index) {
            let rhs_end = statement_end(tokens, rhs_start);
            for offset in discarded_expr_reservation_offsets(&tokens[rhs_start..rhs_end]) {
                if seen.insert(offset) {
                    sites.push(offset);
                }
            }
            index = rhs_start;
            continue;
        }
        if token.text == "drop"
            && index
                .checked_sub(1)
                .is_none_or(|prev| !matches!(tokens[prev].text, "fn" | "."))
            && let Some(open) = call_open(tokens, index + 1)
        {
            let after_drop = after_pair(tokens, open, "(", ")");
            if after_drop > open + 1 {
                for offset in discarded_expr_reservation_offsets(&tokens[open + 1..after_drop - 1])
                {
                    if seen.insert(offset) {
                        sites.push(offset);
                    }
                }
            }
            index = open + 1;
            continue;
        }
        if token.text == "."
            && tokens
                .get(index + 1)
                .is_some_and(|next| requires_result_handling(next.text))
            && let Some(open) = call_open(tokens, index + 2)
        {
            let after_call = after_pair(tokens, open, "(", ")");
            if call_chain_silently_discards_unit(tokens, after_call) {
                let offset = tokens[index + 1].offset;
                if seen.insert(offset) {
                    sites.push(offset);
                }
            }
            index = after_call;
            continue;
        }
        index += 1;
    }
    sites.sort_unstable();
    sites
}

/// Reviewed `std::thread::sleep` and `tokio::time::sleep` call sites in
/// `crates/*/tests/**/*.rs`. New tests synchronize on events or a virtual clock instead.
/// Raise a count only for a test of a real timeout or process lifecycle.
const TEST_WALL_CLOCK_SLEEP_ALLOWLIST: &[(&str, usize)] = &[
    ("crates/goose-cli/tests/batch2_lifecycle.rs", 3),
    ("crates/goose-cli/tests/batch3_cli.rs", 1),
    ("crates/goose-cli/tests/it/flock_ops_cli.rs", 2),
    ("crates/goose-cli/tests/it/idle_exit_cli.rs", 1),
    ("crates/goose-cli/tests/it/job_workflow.rs", 6),
    ("crates/goose-cli/tests/unit/job_ref.rs", 3),
    ("crates/goose-cli/tests/workspace_reload_cli.rs", 2),
    ("crates/goose-control/tests/it/authn_authz_e2e.rs", 1),
    ("crates/goose-control/tests/it/common/mock_s3.rs", 1),
    ("crates/goose-control/tests/it/control_plane_e2e.rs", 1),
    ("crates/goose-control/tests/it/distributed_faults.rs", 5),
    (
        "crates/goose-control/tests/it/http_control_plane_contract.rs",
        1,
    ),
    ("crates/goose-control/tests/it/iceberg_s3_e2e.rs", 1),
    ("crates/goose-control/tests/it/jobs_http.rs", 6),
    ("crates/goose-control/tests/it/pgwire_e2e.rs", 1),
    ("crates/goose-control/tests/it/pool_routing_e2e.rs", 1),
    ("crates/goose-control/tests/it/unit/pool.rs", 1),
    (
        "crates/goose-control/tests/it/worker_and_provisioners_e2e.rs",
        1,
    ),
    (
        "crates/goose-control/tests/result_cache_and_affinity_admission.rs",
        4,
    ),
    ("crates/goose-dataframe/tests/audit_fix_c.rs", 1),
    ("crates/goose-dataframe/tests/it/cooperative_scan.rs", 1),
    ("crates/goose-dataframe/tests/it/database.rs", 1),
    ("crates/goose-dataframe/tests/it/ffi.rs", 2),
    ("crates/goose-dataframe/tests/it/session_metadata.rs", 1),
    ("crates/goose-exec/tests/goose_scan_ceiling.rs", 1),
    ("crates/goose-exec/tests/it/distributed_fix_g.rs", 1),
    ("crates/goose-exec/tests/it/memory_pool.rs", 1),
    ("crates/goose-exec/tests/it/pull_shuffle.rs", 1),
    ("crates/goose-exec/tests/it/work_lease_and_dag.rs", 2),
    ("crates/goose-exec/tests/speculative_execution.rs", 3),
    (
        "crates/goose-exec/tests/unit/distributed/cluster_cancellation_tests.rs",
        1,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/cluster_exchange_stream_tests.rs",
        2,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/cluster_stage_dag_tests.rs",
        2,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/cluster_tests.rs",
        3,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/transport_reactor_tests.rs",
        2,
    ),
    (
        "crates/goose-exec/tests/unit/distributed/transport_tests.rs",
        3,
    ),
    (
        "crates/goose-exec/tests/unit/engine/pipeline_scan_timer_tests.rs",
        3,
    ),
    (
        "crates/goose-exec/tests/unit/engine/pipeline_union_tests.rs",
        3,
    ),
    ("crates/goose-exec/tests/unit/operators/hash_join.rs", 1),
    ("crates/goose-exec/tests/unit/pool.rs", 4),
    ("crates/goose-exec/tests/unit/pool_sim.rs", 1),
    ("crates/goose-io/tests/it/remote_storage.rs", 1),
    ("crates/goose-io/tests/text_storage.rs", 1),
    ("crates/goose-io/tests/unit/aws_credentials.rs", 1),
    ("crates/goose-io/tests/unit/goose_db/remote.rs", 1),
    ("crates/goose-io/tests/unit/io_channel.rs", 1),
    ("crates/goose-io/tests/unit/object_store.rs", 1),
    ("crates/goose-io/tests/unit/opendal_store.rs", 3),
    ("crates/goose-io/tests/unit/opendal_store/backoff.rs", 2),
    ("crates/goose-io/tests/unit/opendal_store/multipart.rs", 3),
    ("crates/goose-io/tests/unit/prefetch.rs", 3),
    ("crates/goose-io/tests/unit/shuffle_store.rs", 1),
    ("crates/goose-vector/tests/execution/spill_workspace.rs", 1),
    ("crates/goose-vector/tests/lean_trace_export.rs", 1),
];

const TEST_WALL_CLOCK_SLEEPS: Ratchet<'_> = Ratchet {
    name: "TEST_WALL_CLOCK_SLEEP_ALLOWLIST",
    allowlist: TEST_WALL_CLOCK_SLEEP_ALLOWLIST,
    calls: "wall-clock sleep",
    rule: "do not wait on the wall clock with thread::sleep/tokio::time::sleep in tests; synchronize with a barrier, channel, notification or condition variable, or drive time with SimRuntime or #[tokio::test(start_paused = true)]. If the test covers a real timeout or process lifecycle, say so in a comment at the call and raise the file's entry",
};

fn is_crate_test_path(path: &str) -> bool {
    path.strip_prefix("crates/")
        .and_then(|path| path.split_once('/'))
        .is_some_and(|(_, relative)| relative.starts_with("tests/") && relative.ends_with(".rs"))
}

/// Returns the index after the body of the function that the `#[tokio::test(..)]`
/// attribute at `start` runs on a paused clock, where `tokio::time::sleep` is virtual.
fn paused_test_end(tokens: &[Token<'_>], start: usize) -> Option<usize> {
    let mut end = after_pair(tokens, start + 1, "[", "]");
    let attribute = &tokens[start..end];
    if !is_async_test_attribute(attribute)
        || !(0..attribute.len())
            .any(|index| starts_with(&attribute[index..], &["start_paused", "=", "true"]))
    {
        return None;
    }
    while starts_with(&tokens[end..], &["#", "["]) {
        end = after_pair(tokens, end + 1, "[", "]");
    }
    let body = tokens[end..].iter().position(|token| token.text == "{")?;
    Some(after_pair(tokens, end + body, "{", "}"))
}

/// Finds the wall-clock sleeps in the tokens of a test source as offsets in source order.
///
/// Paths resolve through the imports of the file as in [`unmanaged_sites`], so renamed,
/// grouped and glob imports count where they are used. A bare name counts only where it
/// is called, so a local variable named `sleep` does not.
fn wall_clock_sleep_sites(tokens: &[Token<'_>]) -> Vec<usize> {
    let imports = Imports::collect(tokens);
    let mut sites = Vec::new();
    let mut paused_end = 0;
    let mut index = 0;
    while let Some(token) = tokens.get(index) {
        if token.text == "#" {
            let open = index + 1 + usize::from(text_at(tokens, index + 1) == "!");
            if text_at(tokens, open) == "[" {
                paused_end = paused_test_end(tokens, index).unwrap_or(paused_end);
                index = after_pair(tokens, open, "[", "]");
                continue;
            }
        }
        if let Some(end) = inert_macro_end(tokens, index) {
            index = end;
            continue;
        }
        if token.text == "use"
            && let Some(end) = use_item_end(tokens, index)
        {
            index = end + 1;
            continue;
        }
        if token.text == "." && tokens.get(index + 1).is_some_and(is_word) {
            index += 2;
            continue;
        }
        // The imports of the file do not apply to a path rooted at `::`.
        let rooted = starts_with(&tokens[index..], &[":", ":"]);
        let start = index + if rooted { 2 } else { 0 };
        if !tokens.get(start).is_some_and(is_word) {
            index += 1;
            continue;
        }
        let mut path = vec![tokens[start].text];
        let mut end = start + 1;
        while starts_with(&tokens[end..], &[":", ":"]) && tokens.get(end + 2).is_some_and(is_word) {
            path.push(tokens[end + 2].text);
            end += 3;
        }
        index = end;
        if path.len() == 1
            && (text_at(tokens, end) != "("
                || start
                    .checked_sub(1)
                    .is_some_and(|prev| tokens[prev].text == "fn"))
        {
            continue;
        }
        let paths = if rooted {
            vec![path]
        } else {
            imports.expand(&path)
        };
        let counts = paths.iter().any(|path| {
            let local = path
                .iter()
                .take_while(|segment| matches!(**segment, "crate" | "self" | "super"))
                .count();
            match &path[local..] {
                ["thread", "sleep"] | ["std", "thread", "sleep"] => true,
                ["tokio", "time", "sleep"] => start >= paused_end,
                _ => false,
            }
        });
        if counts {
            sites.push(tokens[start].offset);
        }
    }
    sites
}

/// Exact allowlist of `IoMemoryCharge::new` calls inside spill production sources.
/// Only `crates/goose-io/src/spill.rs` may charge the operator data pool directly, and only for:
/// (1) large non-cgroup host (`> 8 GiB`) opportunistic 128 KiB async writer buffers (falling back
///     to compact `SpillWriterCharge` on saturation), and
/// (2) `tmpfs`/`ramfs` memory-backed spill file pages.
const SPILL_DATA_POOL_CHARGE_ALLOWLIST: &[(&str, usize)] = &[("crates/goose-io/src/spill.rs", 2)];

fn is_spill_isolation_path(path: &str) -> bool {
    path == "crates/goose-io/src/spill.rs"
        || path.starts_with("crates/goose-io/src/spill/")
        || path == "crates/goose-exec/src/spill_arbiter.rs"
}

fn spill_data_pool_charge_sites(tokens: &[Token<'_>]) -> Vec<usize> {
    let mut sites = Vec::new();
    for index in 0..tokens.len() {
        if tokens[index].text == "IoMemoryCharge"
            && text_at(tokens, index + 1) == ":"
            && text_at(tokens, index + 2) == ":"
            && text_at(tokens, index + 3) == "new"
            && call_open(tokens, index + 4).is_some()
        {
            sites.push(tokens[index].offset);
        }
    }
    sites
}

fn check_spill_isolation(path: &str, source: &str, tokens: &[Token<'_>]) -> Result<(), String> {
    if !is_spill_isolation_path(path) {
        return Ok(());
    }
    for (index, token) in tokens.iter().enumerate() {
        if token.text == "try_reserve_spill_workspace" {
            return Err(source_violation(
                path,
                source,
                token.offset,
                "spill code must use SpillWorkspace / SpillPermit / SpillWriterCharge instead of try_reserve_spill_workspace",
            ));
        }
        if token.text == "METERED_ENCODE_LOCK" {
            return Err(source_violation(
                path,
                source,
                token.offset,
                "spill code must use the FIFO SpillWorkspace protocol instead of non-FIFO METERED_ENCODE_LOCK",
            ));
        }
        if token.text == "try_reserve"
            && index > 0
            && (tokens[index - 1].text == "."
                || (index >= 2 && tokens[index - 1].text == ":" && tokens[index - 2].text == ":"))
            && call_open(tokens, index + 1).is_some()
        {
            return Err(source_violation(
                path,
                source,
                token.offset,
                "spill code must not bypass SpillWorkspace by calling try_reserve directly on ContainerMemory",
            ));
        }
    }

    let allowed = SPILL_DATA_POOL_CHARGE_ALLOWLIST
        .iter()
        .find(|(entry, _)| *entry == path)
        .map_or(0, |&(_, count)| count);
    let sites = spill_data_pool_charge_sites(tokens);
    if sites.len() > allowed {
        let offset = sites[allowed];
        return Err(source_violation(
            path,
            source,
            offset,
            &format!(
                "spill code must use SpillWriterCharge / SpillPermit (backed by SpillWorkspace) instead of charging the data pool via IoMemoryCharge::new ({allowed} reviewed in this file; see SPILL_DATA_POOL_CHARGE_ALLOWLIST in xtask/src/policy.rs)"
            ),
        ));
    }
    if sites.len() == allowed {
        return Ok(());
    }
    let found = sites.len();
    let fix = if found == 0 {
        "remove the entry".to_owned()
    } else {
        format!("lower the entry to (\"{path}\", {found})")
    };
    Err(format!(
        "{path}: {found} IoMemoryCharge::new call sites remain, fewer than the {allowed} reviewed in SPILL_DATA_POOL_CHARGE_ALLOWLIST in xtask/src/policy.rs; {fix}"
    ))
}

fn check_spill_isolation_allowlist(
    allowlist: &[(&str, usize)],
    checked_src: &BTreeSet<&str>,
) -> Result<(), String> {
    for &(path, count) in allowlist {
        if !checked_src.contains(path) || !is_spill_isolation_path(path) {
            return Err(format!(
                "{path}: SPILL_DATA_POOL_CHARGE_ALLOWLIST in xtask/src/policy.rs names a missing or non-spill production source; remove the entry"
            ));
        }
        if count == 0 {
            return Err(format!(
                "{path}: SPILL_DATA_POOL_CHARGE_ALLOWLIST in xtask/src/policy.rs reviews no call site; remove the entry"
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
fn check_source(path: &str, source: &str) -> Result<(), String> {
    check_file(path, source, false)
}

/// Checks one Rust source. A `test_only` file is declared by a test-only module, so the
/// library rules skip it; the host rules still apply.
fn check_file(path: &str, source: &str, test_only: bool) -> Result<(), String> {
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

fn check_clean_sheet(path: &str, source: &str) -> Result<(), String> {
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

/// Directory that holds the files of child modules declared in `path`.
fn module_directory(path: &str) -> String {
    let (directory, file) = path.rsplit_once('/').unwrap_or(("", path));
    if matches!(file, "lib.rs" | "main.rs" | "mod.rs") || directory.ends_with("/src/bin") {
        directory.to_owned()
    } else {
        format!("{directory}/{}", file.trim_end_matches(".rs"))
    }
}

/// Files and directory prefixes (ending in `/`) of the top-level `mod name;` declarations
/// in `source` that are compiled only for tests.
fn test_module_paths(path: &str, source: &str) -> Vec<String> {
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

fn crate_source_path(path: &str) -> Option<&str> {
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

fn check_src_cfg(path: &str, source: &str) -> Result<(), String> {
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

fn check_src_directories<'a>(paths: impl IntoIterator<Item = &'a str>) -> Result<(), String> {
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

fn check_src_snapshot_path(path: &str) -> Result<(), String> {
    if path.contains("/src/") && (path.ends_with(".snap") || path.contains("/snapshots/")) {
        return Err(format!(
            "{path}: snapshot files must live under crate tests/ rather than src/"
        ));
    }
    Ok(())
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
            checked_src.insert(path.as_str());
        }
        if counts_unmanaged(path, test_only) {
            counted.insert(path.as_str());
        }
    }
    check_unmanaged_allowlist(UNMANAGED_ALLOWLIST, &counted)?;
    DISCARDED_RESERVATIONS.check_entries(&checked_src)?;
    let checked_tests = sources
        .iter()
        .map(|(path, _)| path.as_str())
        .filter(|path| is_crate_test_path(path))
        .collect();
    TEST_WALL_CLOCK_SLEEPS.check_entries(&checked_tests)?;
    check_spill_isolation_allowlist(SPILL_DATA_POOL_CHARGE_ALLOWLIST, &checked_src)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    const LIB: &str = "crates/goose-exec/src/lib.rs";

    #[test]
    fn members_inherit_all_dependency_kinds() {
        for kind in ["dependencies", "dev-dependencies", "build-dependencies"] {
            for prefix in ["", "target.'cfg(unix)'."] {
                let section = format!("[{prefix}{kind}]");
                check_inheritance(&format!(
                    "{section}\na.workspace = true\nb = {{ workspace = true, features = ['extra'] }}"
                ))
                .unwrap();
                for spec in ["'1'", "{ version = '1' }", "{ path = '../local' }"] {
                    let err = check_inheritance(&format!("{section}\na = {spec}")).unwrap_err();
                    assert!(err.contains(kind) && err.contains("declare a "));
                }
            }
        }
    }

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
                "crates/goose-test-utils/src/dst/scenario.rs",
                "crates/goose-test-utils/src/bin/goose-dst.rs",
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
            "crates/goose-test-utils/src/dst/mod.rs",
        ] {
            assert!(counts_unmanaged(path, false), "{path}");
            assert!(!counts_unmanaged(path, true), "{path}");
        }
        for path in [
            "crates/goose-common/src/runtime/sim.rs",
            "crates/goose-common/src/global.rs",
            "crates/goose-exec/tests/a.rs",
            "crates/goose-bench/src/lib.rs",
            "xtask/src/policy.rs",
        ] {
            assert!(!counts_unmanaged(path, false), "{path}");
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
    fn rejects_silently_discarded_memory_reservation_results() {
        for bad in [
            "fn f(r: &mut R) { let _ = r.try_grow(16); }",
            "fn f(r: &mut R) { let _ = r.try_resize(0); }",
            "fn f(r: &mut R) { let (_) = r.try_grow(16); }",
            "fn f(r: &mut R) { let _: Result<(), E> = r.try_resize(16); }",
            "fn f(r: &mut R) { let _ = r.try_grow(16).ok(); }",
            "fn f(r: &mut R) { let _ = r.try_resize(16).is_ok(); }",
            "fn f(r: &mut R) { r.try_grow(16).ok(); }",
            "fn f(r: &mut R) { r.try_resize(16).ok(); }",
            "fn f(r: &mut R) { r.try_grow(16).map_err(wrap).ok(); }",
            "fn f(r: &mut R) { r.try_grow(16).unwrap_or(()); }",
            "fn f(r: &mut R) { r.try_resize(16).unwrap_or_default(); }",
            "fn f(r: &mut R) { r.try_grow(16).map_err(wrap).unwrap_or(()); }",
            "fn f(r: &mut R) { r.try_resize(16).ok().unwrap_or_default(); }",
            "fn f(r: &mut R) { let _ = r.try_grow(16).map_err(wrap); }",
            "fn f(r: &mut R) { drop(r.try_grow(16)); }",
            "fn f(r: &mut R) { drop(r.try_grow(16).ok()); }",
            "fn f(r: &mut R) { std::mem::drop(r.try_resize(16)); }",
            "fn f(r: &mut R) { let _ = { work(); r.try_grow(16) }; }",
            "fn f(r: &mut R) { let _ = { r.try_resize(16).ok(); 0 }; }",
            "fn f(r: &mut R) { let _ = if cond { r.try_grow(16) } else { Ok(()) }; }",
            "fn f(r: &mut R) { let _ = if cond { Ok(()) } else { r.try_resize(16) }; }",
        ] {
            let err = check_source(LIB, bad).unwrap_err();
            assert!(
                err.contains("do not silently discard MemoryReservation::try_grow/try_resize"),
                "{bad}: {err}"
            );
            assert!(
                check_source("crates/goose-exec/tests/a.rs", bad).is_ok(),
                "{bad}"
            );
            assert!(check_file(LIB, bad, true).is_ok(), "{bad}");
            let in_test = format!("#[cfg(test)] mod tests {{ {bad} }}");
            assert!(check_source(LIB, &in_test).is_ok(), "{bad}");
        }

        // `let _ = r.try_grow(16).ok();` and `let _ = r.try_grow(16).unwrap_or(());`
        // each count as one site, not two.
        for single in [
            "fn f(r: &mut R) { let _ = r.try_grow(16).ok(); }",
            "fn f(r: &mut R) { let _ = r.try_grow(16).unwrap_or(()); }",
            "fn f(r: &mut R) { let _ = r.try_resize(16).unwrap_or_default(); }",
        ] {
            assert_eq!(
                discarded_reservation_sites(&production_tokens(single)).len(),
                1,
                "{single}"
            );
        }

        for good in [
            "fn f(r: &mut R) -> Result<(), E> { r.try_grow(16)?; Ok(()) }",
            "fn f(r: &mut R) -> Result<(), E> { r.try_resize(16)?; Ok(()) }",
            "fn f(r: &mut R) -> Option<()> { r.try_grow(16).ok()?; Some(()) }",
            "fn f(r: &mut R) -> Option<()> { r.try_resize(16).ok()?; Some(()) }",
            "fn f(r: &mut R) -> Option<()> { r.try_grow(16).ok() }",
            "fn f(r: &mut R) { if let Some(()) = r.try_grow(16).ok() { work(); } }",
            "fn f(r: &mut R) { if r.try_grow(16).ok().is_some() { work(); } }",
            "fn f(r: &mut R) { if r.try_grow(16).is_ok() { work(); } }",
            "fn f(r: &mut R) { if let Err(e) = r.try_resize(16) { handle(e); } }",
            "fn f(r: &mut R) { r.try_grow(16).unwrap_or_else(|e| handle(e)); }",
            "fn f(r: &mut R) -> bool { r.try_grow(16).map(|()| true).unwrap_or(false) }",
            "fn f(r: &mut R) -> Result<(), E> { let _ = r.try_grow(16)?; Ok(()) }",
            "fn f(r: &mut R) -> Result<(), E> { let _ = r.try_grow(16).map_err(wrap)?; Ok(()) }",
            "fn f(r: &mut R) -> Result<(), E> { let _ = r.try_resize(16).or_else(|_| spill())?; Ok(()) }",
            "fn f(r: &mut R) { let _ = r.try_grow(16).unwrap_or_else(|e| handle(e)); }",
            "fn f(r: &mut R) -> Result<(), E> { let _ = arbiter.retry(|| r.try_resize(16), check)?; Ok(()) }",
            "fn f(r: &mut R) { let _ = helper(r.try_grow(16)); }",
            "fn f(r: &mut R) { let _ = |x: usize| r.try_grow(x); }",
            "fn f(r: &mut R) { let _ = { if r.try_grow(16).is_ok() { work(); } 42 }; }",
            "fn f(r: &mut R) { let _ = if r.try_grow(16).is_ok() { 1 } else { 2 }; }",
            "fn f(r: &mut R) { let _ = if let Err(e) = r.try_grow(16) { handle(e); }; }",
            "fn f(r: &mut R) { let _ = match r.try_resize(16) { Ok(()) => 1, Err(_) => 2 }; }",
            "fn f(r: &mut R) { r.shrink(16); r.clear(); }",
            "fn f() { let _ = stringify!(let _ = r.try_grow(16); r.try_resize(16).ok();); }",
            "// let _ = r.try_grow(16);\nconst S: &str = \"r.try_resize(0).ok()\";",
        ] {
            assert!(check_source(LIB, good).is_ok(), "{good}");
        }
    }

    #[test]
    fn discarded_reservations_have_no_exceptions() {
        assert_eq!(DISCARDED_RESERVATION_ALLOWLIST, []);
        for path in [
            "crates/goose-exec/src/operators/hash_join/build.rs",
            "crates/goose-exec/src/operators/sort/merge.rs",
            "crates/goose-exec/src/primitives/pipeline.rs",
        ] {
            for call in ["let _ = r.try_resize(0);", "r.try_grow(1).ok();"] {
                let source = format!("\nfn f(r: &mut R) {{ {call} }}");
                let error = check_source(path, &source).unwrap_err();
                assert!(error.starts_with(&format!("{path}:2: ")), "{error}");
                assert!(error.contains("(0 reviewed in this file"), "{error}");
            }
        }
    }

    #[test]
    fn ratchets_reject_added_removed_and_stale_sites() {
        fn ratchet<'a>(allowlist: &'a [(&'a str, usize)]) -> Ratchet<'a> {
            Ratchet {
                name: "LIST",
                allowlist,
                calls: "sleep",
                rule: "do not sleep",
            }
        }
        let path = "crates/goose-exec/tests/a.rs";
        let source = "a\nb\nc";
        let two = [(path, 2)];
        let check = |sites: &[usize]| ratchet(&two).check_sites(path, source, sites);
        assert_eq!(check(&[0, 2]), Ok(()));
        let error = check(&[0, 2, 4]).unwrap_err();
        assert!(
            error.starts_with(&format!("{path}:3: do not sleep (2 reviewed")),
            "{error}"
        );
        let error = check(&[0]).unwrap_err();
        assert!(
            error.ends_with(&format!("lower the entry to (\"{path}\", 1)")),
            "{error}"
        );
        let error = check(&[]).unwrap_err();
        assert!(error.ends_with("remove the entry"), "{error}");
        assert!(ratchet(&[]).check_sites(path, source, &[0]).is_err());

        let checked = BTreeSet::from([path]);
        assert_eq!(ratchet(&two).check_entries(&checked), Ok(()));
        for stale in [("crates/goose-exec/tests/gone.rs", 1), (path, 0)] {
            let error = ratchet(&[stale]).check_entries(&checked).unwrap_err();
            assert!(error.starts_with(&format!("{}: LIST", stale.0)), "{error}");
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

    #[test]
    fn spill_isolation_blocks_bypass_and_enforces_exact_allowlist() {
        for path in [
            "crates/goose-io/src/spill/codec.rs",
            "crates/goose-io/src/spill/object.rs",
            "crates/goose-exec/src/spill_arbiter.rs",
        ] {
            for bad in [
                "fn f(b: &ContainerMemory) { let _ = b.try_reserve(64, \"spill\"); }",
                "fn f(b: &ContainerMemory) { let _ = ContainerMemory::try_reserve(b, 64, \"spill\"); }",
                "fn f(b: &ContainerMemory) { let _ = b.try_reserve_spill_workspace(64, \"spill\"); }",
                "static METERED_ENCODE_LOCK: () = ();",
                "fn f(b: Option<ContainerMemory>) { let _ = IoMemoryCharge::new(b); }",
            ] {
                assert!(
                    check_spill_isolation(path, bad, &production_tokens(bad)).is_err(),
                    "{path}: expected rejection for `{bad}`"
                );
            }

            for good in [
                "fn f(ws: &Arc<SpillWorkspace>) { let _ = ws.acquire_permit(64, \"encode\"); }",
                "fn f(ws: Option<Arc<SpillWorkspace>>) { let _ = SpillWriterCharge::new(ws); }",
                "fn f(x: &Budget) { let _ = x.try_reserve_staging(64, 1); let _ = x.try_reserve_quota(64); }",
                "// b.try_reserve(64, \"x\"); METERED_ENCODE_LOCK\nconst DOC: &str = \"try_reserve_spill_workspace\";",
            ] {
                assert!(
                    check_spill_isolation(path, good, &production_tokens(good)).is_ok(),
                    "{path}: expected allow for `{good}`"
                );
            }
        }

        let spill_rs = "crates/goose-io/src/spill.rs";
        let two_charges = "fn f(b: Option<ContainerMemory>) { let _ = IoMemoryCharge::new(b.clone()); let _ = IoMemoryCharge::new(b); }";
        assert!(
            check_spill_isolation(spill_rs, two_charges, &production_tokens(two_charges)).is_ok()
        );
        let three_charges = format!(
            "{two_charges} fn g(b: Option<ContainerMemory>) {{ let _ = IoMemoryCharge::new(b); }}"
        );
        assert!(
            check_spill_isolation(spill_rs, &three_charges, &production_tokens(&three_charges))
                .is_err()
        );
        let one_charge = "fn f(b: Option<ContainerMemory>) { let _ = IoMemoryCharge::new(b); }";
        assert!(
            check_spill_isolation(spill_rs, one_charge, &production_tokens(one_charge)).is_err()
        );

        let checked: BTreeSet<_> = [spill_rs].into_iter().collect();
        assert!(
            check_spill_isolation_allowlist(SPILL_DATA_POOL_CHARGE_ALLOWLIST, &checked).is_ok()
        );
        assert!(
            check_spill_isolation_allowlist(&[("crates/goose-io/src/other.rs", 1)], &checked)
                .is_err()
        );
        assert!(check_spill_isolation_allowlist(&[(spill_rs, 0)], &checked).is_err());
    }
}
