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

//! Ratchet checks for `thread_local!`, `task_local!`, and process-global static singletons.

use std::collections::BTreeSet;

use crate::policy::allowlists::AMBIENT_GLOBAL_CONTEXT_ALLOWLIST;
use crate::policy::allowlists::PROCESS_SINGLETON_ALLOWLIST;
use crate::policy::allowlists::Ratchet;
use crate::policy::allowlists::TASK_LOCAL_ALLOWLIST;
use crate::policy::allowlists::THREAD_LOCAL_ALLOWLIST;
use crate::policy::tokens::Imports;
use crate::policy::tokens::Token;
use crate::policy::tokens::after_generics;
use crate::policy::tokens::after_pair;
use crate::policy::tokens::inert_macro_end;
use crate::policy::tokens::is_word;
use crate::policy::tokens::text_at;
use crate::policy::tokens::use_item_end;

pub const AMBIENT_GLOBAL_CONTEXT: Ratchet<'_> = Ratchet {
    name: "AMBIENT_GLOBAL_CONTEXT_ALLOWLIST",
    allowlist: AMBIENT_GLOBAL_CONTEXT_ALLOWLIST,
    calls: "ambient GlobalContext/IoGlobalContext/HostIoScheduler::current",
    rule: "do not introduce new GlobalContext::current(), IoGlobalContext::current(), or HostIoScheduler::current() fallbacks in production sources; pass &GlobalContext explicitly",
};

pub const TASK_LOCALS: Ratchet<'_> = Ratchet {
    name: "TASK_LOCAL_ALLOWLIST",
    allowlist: TASK_LOCAL_ALLOWLIST,
    calls: "task_local! static",
    rule: "do not introduce tokio::task_local! runtime state; pass request/query context explicitly",
};

pub const THREAD_LOCALS: Ratchet<'_> = Ratchet {
    name: "THREAD_LOCAL_ALLOWLIST",
    allowlist: THREAD_LOCAL_ALLOWLIST,
    calls: "thread_local! static",
    rule: "thread_local! is restricted to reviewed pure performance caches (never query, tenant, deadline, catalog, or error state)",
};

pub const PROCESS_SINGLETONS: Ratchet<'_> = Ratchet {
    name: "PROCESS_SINGLETON_ALLOWLIST",
    allowlist: PROCESS_SINGLETON_ALLOWLIST,
    calls: "process-global static singleton",
    rule: "process-global statics (OnceLock/LazyLock/locks/atomics/static mut) are restricted to reviewed immutable static facts, hardware probes, allocator hooks, or opaque ID counters; pass live runtime resources explicitly",
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum LocalKind {
    Task,
    Thread,
}

fn is_singleton_type_token(text: &str) -> bool {
    matches!(
        text,
        "OnceLock"
            | "LazyLock"
            | "Mutex"
            | "ReentrantMutex"
            | "RwLock"
            | "Condvar"
            | "Once"
            | "RefCell"
            | "Cell"
            | "UnsafeCell"
            | "AtomicBool"
            | "AtomicU8"
            | "AtomicU16"
            | "AtomicU32"
            | "AtomicU64"
            | "AtomicUsize"
            | "AtomicI8"
            | "AtomicI16"
            | "AtomicI32"
            | "AtomicI64"
            | "AtomicIsize"
            | "AtomicPtr"
    )
}

fn macro_close_delim(open: &str) -> Option<&'static str> {
    match open {
        "{" => Some("}"),
        "(" => Some(")"),
        "[" => Some("]"),
        _ => None,
    }
}

/// Parses a Rust path (`[::] ident (:: ident)*`) starting at `start`.
fn parse_path<'a>(tokens: &[Token<'a>], start: usize) -> Option<(Vec<&'a str>, usize)> {
    let mut index = start;
    if text_at(tokens, index) == ":" && text_at(tokens, index + 1) == ":" {
        index += 2;
    }
    let first = tokens.get(index)?;
    if !is_word(first) {
        return None;
    }
    let mut path = vec![first.text];
    index += 1;
    while text_at(tokens, index) == ":"
        && text_at(tokens, index + 1) == ":"
        && tokens.get(index + 2).is_some_and(is_word)
    {
        path.push(tokens[index + 2].text);
        index += 3;
    }
    Some((path, index))
}

/// Matches a `thread_local!` or `task_local!` macro invocation (including `use ... as` aliases)
/// starting at `index`, returning `(kind, open_delim_index, index_after_close_delim)`.
fn match_local_macro(
    tokens: &[Token<'_>],
    index: usize,
    imports: &Imports<'_>,
) -> Option<(LocalKind, usize, usize)> {
    let (path, end) = parse_path(tokens, index)?;
    if text_at(tokens, end) != "!" {
        return None;
    }
    let open_idx = end + 1;
    let open = text_at(tokens, open_idx);
    let close = macro_close_delim(open)?;
    let mut kind = None;
    for candidate in std::iter::once(path.clone()).chain(imports.expand(&path)) {
        match candidate.last().copied() {
            Some("task_local") => {
                kind = Some(LocalKind::Task);
                break;
            }
            Some("thread_local") => {
                kind = Some(LocalKind::Thread);
                break;
            }
            _ => {}
        }
    }
    let kind = kind?;
    let after_close = after_pair(tokens, open_idx, open, close);
    Some((kind, open_idx, after_close))
}

/// Returns whether `tokens[index]` is a `static [mut] IDENT :` declaration (not `'static`).
/// Returns `(is_mut, type_start_index)`.
fn parse_static_header(tokens: &[Token<'_>], index: usize) -> Option<(bool, usize)> {
    if text_at(tokens, index) != "static" || (index > 0 && tokens[index - 1].text == "'") {
        return None;
    }
    let is_mut = text_at(tokens, index + 1) == "mut";
    let name_index = index + 1 + usize::from(is_mut);
    if tokens.get(name_index).is_some_and(is_word) && text_at(tokens, name_index + 1) == ":" {
        Some((is_mut, name_index + 2))
    } else {
        None
    }
}

/// Finds the end of a balanced type expression starting at `start`, stopping at a top-level
/// `=` or `;` (ignoring `;` inside `[T; N]`).
fn balanced_type_end(tokens: &[Token<'_>], start: usize) -> usize {
    let mut index = start;
    while let Some(token) = tokens.get(index) {
        index = match token.text {
            "=" | ";" => return index,
            "(" => after_pair(tokens, index, "(", ")"),
            "[" => after_pair(tokens, index, "[", "]"),
            "{" => after_pair(tokens, index, "{", "}"),
            "<" => after_generics(tokens, index).unwrap_or(index + 1),
            _ => index + 1,
        };
    }
    tokens.len()
}

/// Finds the end of a balanced expression or item ending at top-level `;`.
fn statement_end(tokens: &[Token<'_>], start: usize) -> usize {
    let mut index = start;
    while let Some(token) = tokens.get(index) {
        index = match token.text {
            ";" => return index,
            "(" => after_pair(tokens, index, "(", ")"),
            "[" => after_pair(tokens, index, "[", "]"),
            "{" => after_pair(tokens, index, "{", "}"),
            _ => index + 1,
        };
    }
    tokens.len()
}

/// Skips a function pointer return type (`-> <Ret>`) inside a type expression, stopping before
/// a top-level delimiter `,`, `)`, `]`, `>`, `=`, or `;` (while preserving nested `fn(...) ->
/// ...`).
fn skip_return_type(tokens: &[Token<'_>], start: usize) -> usize {
    let mut index = start;
    while let Some(token) = tokens.get(index) {
        if token.text == "fn" && text_at(tokens, index + 1) == "(" {
            index = after_pair(tokens, index + 1, "(", ")");
            if text_at(tokens, index) == "-" && text_at(tokens, index + 1) == ">" {
                index += 2;
            }
            continue;
        }
        index = match token.text {
            "," | ")" | "]" | "=" | ";" => return index,
            ">" if index == 0 || tokens[index - 1].text != "-" => return index,
            "(" => after_pair(tokens, index, "(", ")"),
            "[" => after_pair(tokens, index, "[", "]"),
            "{" => after_pair(tokens, index, "{", "}"),
            "<" => after_generics(tokens, index).unwrap_or(index + 1),
            _ => index + 1,
        };
    }
    tokens.len()
}

fn qualified_inert_macro_end(tokens: &[Token<'_>], index: usize) -> Option<usize> {
    if let Some(end) = inert_macro_end(tokens, index) {
        return Some(end);
    }
    let (path, end) = parse_path(tokens, index)?;
    let last = *path.last()?;
    if matches!(
        last,
        "cfg"
            | "compile_error"
            | "concat"
            | "concat_bytes"
            | "env"
            | "include_bytes"
            | "include_str"
            | "option_env"
            | "stringify"
    ) && text_at(tokens, end) == "!"
    {
        let close = macro_close_delim(text_at(tokens, end + 1))?;
        return Some(after_pair(tokens, end + 1, text_at(tokens, end + 1), close));
    }
    None
}

fn type_tokens_are_stateful(
    ty: &[Token<'_>],
    imports: &Imports<'_>,
    stateful_aliases: &BTreeSet<&str>,
) -> bool {
    let mut index = 0;
    while let Some(token) = ty.get(index) {
        if let Some(end) = qualified_inert_macro_end(ty, index) {
            index = end;
            continue;
        }
        // Function pointer types (`fn(...) -> Ret`) store code addresses, not state values.
        if token.text == "fn" && text_at(ty, index + 1) == "(" {
            index = after_pair(ty, index + 1, "(", ")");
            if text_at(ty, index) == "-" && text_at(ty, index + 1) == ">" {
                index = skip_return_type(ty, index + 2);
            }
            continue;
        }
        if (is_word(token) || (token.text == ":" && text_at(ty, index + 1) == ":"))
            && let Some((path, end)) = parse_path(ty, index)
        {
            for candidate in std::iter::once(path.clone()).chain(imports.expand(&path)) {
                let stripped = candidate.strip_prefix(&["self"]).unwrap_or(&candidate);
                if (stripped.len() == 1 && stateful_aliases.contains(stripped[0]))
                    || stripped
                        .last()
                        .is_some_and(|seg| is_singleton_type_token(seg))
                {
                    return true;
                }
            }
            index = end;
            continue;
        }
        index += 1;
    }
    false
}

/// Collects file-local `type Alias = ...;` definitions whose right-hand side holds stateful types.
fn collect_stateful_type_aliases<'a>(
    tokens: &[Token<'a>],
    imports: &Imports<'a>,
) -> BTreeSet<&'a str> {
    let mut raw_aliases: Vec<(&'a str, &[Token<'a>])> = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        if let Some(end) = inert_macro_end(tokens, index) {
            index = end;
            continue;
        }
        if tokens[index].text == "type"
            && let Some(name) = tokens.get(index + 1).filter(|t| is_word(t))
        {
            let mut cursor = index + 2;
            if text_at(tokens, cursor) == "<" {
                cursor = after_generics(tokens, cursor).unwrap_or(cursor + 1);
            }
            if text_at(tokens, cursor) == "=" {
                let rhs_start = cursor + 1;
                let rhs_end = statement_end(tokens, rhs_start);
                raw_aliases.push((name.text, &tokens[rhs_start..rhs_end]));
                index = rhs_end.saturating_add(1);
                continue;
            }
        }
        index += 1;
    }
    let mut stateful = BTreeSet::new();
    loop {
        let before = stateful.len();
        for &(name, rhs) in &raw_aliases {
            if !stateful.contains(name) && type_tokens_are_stateful(rhs, imports, &stateful) {
                stateful.insert(name);
            }
        }
        if stateful.len() == before {
            break;
        }
    }
    stateful
}

/// Collects byte offsets of individual top-level `static` declarations inside `kind` macro blocks,
/// including any nested `thread_local!` / `task_local!` blocks inside initializer expressions.
fn scan_local_static_sites(
    tokens: &[Token<'_>],
    imports: &Imports<'_>,
    target: LocalKind,
    sites: &mut Vec<usize>,
) {
    let mut index = 0;
    while index < tokens.len() {
        if let Some(end) = qualified_inert_macro_end(tokens, index) {
            index = end;
            continue;
        }
        if let Some((kind, open_idx, after_close)) = match_local_macro(tokens, index, imports) {
            if after_close > open_idx + 1 {
                let body = &tokens[open_idx + 1..after_close - 1];
                let mut cursor = 0;
                while cursor < body.len() {
                    if let Some(end) = qualified_inert_macro_end(body, cursor) {
                        cursor = end;
                        continue;
                    }
                    if let Some((_, type_start)) = parse_static_header(body, cursor) {
                        if kind == target {
                            sites.push(body[cursor].offset);
                        }
                        let type_end = balanced_type_end(body, type_start);
                        let stmt_end = statement_end(body, type_end);
                        if text_at(body, type_end) == "=" && stmt_end > type_end + 1 {
                            scan_local_static_sites(
                                &body[type_end + 1..stmt_end],
                                imports,
                                target,
                                sites,
                            );
                        }
                        cursor = stmt_end.saturating_add(1);
                        continue;
                    }
                    cursor = match body[cursor].text {
                        "{" => after_pair(body, cursor, "{", "}"),
                        "(" => after_pair(body, cursor, "(", ")"),
                        "[" => after_pair(body, cursor, "[", "]"),
                        _ => cursor + 1,
                    };
                }
            }
            index = after_close;
            continue;
        }
        index += 1;
    }
}

fn local_static_sites(tokens: &[Token<'_>], target: LocalKind) -> Vec<usize> {
    let imports = Imports::collect(tokens);
    let mut sites = Vec::new();
    scan_local_static_sites(tokens, &imports, target, &mut sites);
    sites
}

/// Returns byte offsets of individual `static` declarations inside `task_local!` blocks.
pub fn task_local_sites(tokens: &[Token<'_>]) -> Vec<usize> {
    local_static_sites(tokens, LocalKind::Task)
}

/// Returns byte offsets of individual `static` declarations inside `thread_local!` blocks.
pub fn thread_local_sites(tokens: &[Token<'_>]) -> Vec<usize> {
    local_static_sites(tokens, LocalKind::Thread)
}

fn scan_process_singletons(
    tokens: &[Token<'_>],
    imports: &Imports<'_>,
    stateful_aliases: &BTreeSet<&str>,
    sites: &mut Vec<usize>,
) {
    let mut index = 0;
    while index < tokens.len() {
        if let Some(end) = inert_macro_end(tokens, index) {
            index = end;
            continue;
        }
        if let Some((_, open_idx, after_close)) = match_local_macro(tokens, index, imports) {
            // Skip each local `static NAME: TYPE =` declaration header, but still inspect its
            // initializer expression for nested process-global `static` items.
            if after_close > open_idx + 1 {
                let body = &tokens[open_idx + 1..after_close - 1];
                let mut cursor = 0;
                while cursor < body.len() {
                    if let Some(end) = inert_macro_end(body, cursor) {
                        cursor = end;
                        continue;
                    }
                    if let Some((_, type_start)) = parse_static_header(body, cursor) {
                        let type_end = balanced_type_end(body, type_start);
                        let stmt_end = statement_end(body, type_end);
                        if text_at(body, type_end) == "=" && stmt_end > type_end + 1 {
                            scan_process_singletons(
                                &body[type_end + 1..stmt_end],
                                imports,
                                stateful_aliases,
                                sites,
                            );
                        }
                        cursor = stmt_end.saturating_add(1);
                        continue;
                    }
                    cursor += 1;
                }
            }
            index = after_close;
            continue;
        }
        if let Some((is_mut, type_start)) = parse_static_header(tokens, index) {
            let type_end = balanced_type_end(tokens, type_start);
            if is_mut
                || type_tokens_are_stateful(
                    &tokens[type_start..type_end],
                    imports,
                    stateful_aliases,
                )
            {
                sites.push(tokens[index].offset);
            }
            index = type_end;
            continue;
        }
        index += 1;
    }
}

/// Returns byte offsets of process-global `static` singletons (`static mut` or `static` items
/// whose type uses `OnceLock`, `LazyLock`, locks, cells, or atomics), skipping only the local
/// `static` declarations themselves inside `thread_local!` / `task_local!` blocks while still
/// inspecting their initializer expressions.
pub fn process_singleton_sites(tokens: &[Token<'_>]) -> Vec<usize> {
    let imports = Imports::collect(tokens);
    let stateful_aliases = collect_stateful_type_aliases(tokens, &imports);
    let mut sites = Vec::new();
    scan_process_singletons(tokens, &imports, &stateful_aliases, &mut sites);
    sites
}

fn is_ambient_global_current_path(path: &[&str]) -> bool {
    matches!(
        path.last_chunk::<2>(),
        Some([
            "GlobalContext" | "IoGlobalContext" | "HostIoScheduler",
            "current"
        ])
    )
}

/// Returns byte offsets of production references to `GlobalContext::current`,
/// `IoGlobalContext::current`, and `HostIoScheduler::current` (including imported aliases and
/// function-value references such as `unwrap_or_else(GlobalContext::current)`), skipping `use`
/// items and inert macros such as `stringify!`.
pub fn ambient_global_context_sites(tokens: &[Token<'_>]) -> Vec<usize> {
    let imports = Imports::collect(tokens);
    let mut sites = Vec::new();
    let mut index = 0;
    while index < tokens.len() {
        if let Some(end) = qualified_inert_macro_end(tokens, index) {
            index = end;
            continue;
        }
        if tokens[index].text == "use"
            && let Some(end) = use_item_end(tokens, index)
        {
            index = end + 1;
            continue;
        }
        if (is_word(&tokens[index])
            || (tokens[index].text == ":" && text_at(tokens, index + 1) == ":"))
            && let Some((path, end)) = parse_path(tokens, index)
        {
            let matched = std::iter::once(path.clone())
                .chain(imports.expand(&path))
                .any(|candidate| is_ambient_global_current_path(&candidate));
            if matched {
                sites.push(tokens[index].offset);
            }
            index = end;
            continue;
        }
        index += 1;
    }
    sites
}
