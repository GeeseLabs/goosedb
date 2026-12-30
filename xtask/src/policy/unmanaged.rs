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

//! Unmanaged host clock/entropy/spawn checks and crate-test wall-clock sleep ratchets.

use std::collections::BTreeSet;

use crate::policy::allowlists::MANAGED_CRATES;
use crate::policy::allowlists::MANAGED_HARNESS;
use crate::policy::allowlists::RUNTIME_ADAPTERS;
use crate::policy::allowlists::Ratchet;
use crate::policy::allowlists::TEST_WALL_CLOCK_SLEEP_ALLOWLIST;
use crate::policy::allowlists::UNMANAGED_ALLOWLIST;
use crate::policy::tokens::Imports;
use crate::policy::tokens::Token;
use crate::policy::tokens::after_pair;
use crate::policy::tokens::call_open;
use crate::policy::tokens::inert_macro_end;
use crate::policy::tokens::is_async_test_attribute;
use crate::policy::tokens::is_word;
use crate::policy::tokens::source_violation;
use crate::policy::tokens::starts_with;
use crate::policy::tokens::text_at;
use crate::policy::tokens::use_item_end;

/// A host service that a simulation runtime cannot replay unless it is read through
/// `GlobalContext`, the cooperative morsel pool, or the simulation runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unmanaged {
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

pub const TEST_WALL_CLOCK_SLEEPS: Ratchet<'_> = Ratchet {
    name: "TEST_WALL_CLOCK_SLEEP_ALLOWLIST",
    allowlist: TEST_WALL_CLOCK_SLEEP_ALLOWLIST,
    calls: "wall-clock sleep",
    rule: "do not wait on the wall clock with thread::sleep/tokio::time::sleep in tests; synchronize with a barrier, channel, notification or condition variable, or drive time with SimRuntime or #[tokio::test(start_paused = true)]. If the test covers a real timeout or process lifecycle, say so in a comment at the call and raise the file's entry",
};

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
pub fn unmanaged_sites(tokens: &[Token<'_>]) -> Vec<(usize, Unmanaged)> {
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
pub fn counts_unmanaged(path: &str, test_only: bool) -> bool {
    let mut parts = path.split('/');
    let (Some("crates"), Some(package), Some("src")) = (parts.next(), parts.next(), parts.next())
    else {
        return false;
    };
    !test_only
        && (MANAGED_CRATES.contains(&package)
            || MANAGED_HARNESS
                .iter()
                .any(|entry| path == *entry || (entry.ends_with('/') && path.starts_with(entry))))
        && !RUNTIME_ADAPTERS.iter().any(|adapter| {
            path == *adapter || (adapter.ends_with('/') && path.starts_with(adapter))
        })
}

/// Rejects a counted production source whose unmanaged clock, entropy or spawn call
/// sites differ from its reviewed allowance in `UNMANAGED_ALLOWLIST`, or from zero
/// without an entry. A new site fails where it appears; a removed site fails until the
/// allowance is lowered to match.
pub fn check_unmanaged(path: &str, source: &str, tokens: &[Token<'_>]) -> Result<(), String> {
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
                    "{} ({} reviewed in this file; see UNMANAGED_ALLOWLIST in xtask/src/policy/allowlists.rs)",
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
        "{path}: {clock} clock, {entropy} entropy and {spawn} spawn call sites remain, fewer than the {allowed:?} reviewed in UNMANAGED_ALLOWLIST in xtask/src/policy/allowlists.rs; {fix}"
    ))
}

/// Rejects an allowlist entry that names no counted production source or reviews no
/// call site, so a deleted, renamed or test-only file cannot keep an allowance.
pub fn check_unmanaged_allowlist(
    allowlist: &[(&str, usize, usize, usize)],
    counted: &BTreeSet<&str>,
) -> Result<(), String> {
    for &(path, clock, entropy, spawn) in allowlist {
        if !counted.contains(path) {
            return Err(format!(
                "{path}: UNMANAGED_ALLOWLIST in xtask/src/policy/allowlists.rs names a file that is missing or whose call sites the policy does not count; remove the entry"
            ));
        }
        if clock + entropy + spawn == 0 {
            return Err(format!(
                "{path}: UNMANAGED_ALLOWLIST in xtask/src/policy/allowlists.rs reviews no call site; remove the entry"
            ));
        }
    }
    Ok(())
}

pub fn is_crate_test_path(path: &str) -> bool {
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
pub fn wall_clock_sleep_sites(tokens: &[Token<'_>]) -> Vec<usize> {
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
