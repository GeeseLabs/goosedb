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

//! Memory reservation discard checks and spill workspace isolation checks.

use std::collections::BTreeSet;

use crate::policy::allowlists::DISCARDED_RESERVATION_ALLOWLIST;
use crate::policy::allowlists::Ratchet;
use crate::policy::allowlists::SPILL_DATA_POOL_CHARGE_ALLOWLIST;
use crate::policy::tokens::Imports;
use crate::policy::tokens::Token;
use crate::policy::tokens::after_pair;
use crate::policy::tokens::call_open;
use crate::policy::tokens::inert_macro_end;
use crate::policy::tokens::source_violation;
use crate::policy::tokens::starts_with;
use crate::policy::tokens::text_at;
use crate::policy::tokens::use_item_end;

pub const DISCARDED_RESERVATIONS: Ratchet<'_> = Ratchet {
    name: "DISCARDED_RESERVATION_ALLOWLIST",
    allowlist: DISCARDED_RESERVATION_ALLOWLIST,
    calls: "discarded reservation or spill I/O results",
    rule: "do not silently discard MemoryReservation::try_grow/try_resize or spill I/O results (via `let _ =`, bare `.ok();`, `.unwrap_or(())`/`.unwrap_or_default()`, or `drop(...)`); propagate with `?`, branch explicitly on admission failure (e.g. spill, `.unwrap_or_else(|e| ...)`, or `.ok()?` in an `Option`-returning helper), or use `shrink(...)`/`clear()` when releasing bytes",
};

pub const SPILL_DATA_POOL_CHARGES: Ratchet<'_> = Ratchet {
    name: "SPILL_DATA_POOL_CHARGE_ALLOWLIST",
    allowlist: SPILL_DATA_POOL_CHARGE_ALLOWLIST,
    calls: "IoMemoryCharge::new",
    rule: "spill code must use SpillWriterCharge / SpillPermit (backed by SpillWorkspace) instead of charging the data pool via IoMemoryCharge::new",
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
pub fn discarded_reservation_sites(tokens: &[Token<'_>]) -> Vec<usize> {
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

pub fn is_spill_isolation_path(path: &str) -> bool {
    path == "crates/goose-io/src/exchange_spill/spill.rs"
        || path.starts_with("crates/goose-io/src/exchange_spill/spill/")
        || path == "crates/goose-exec/src/memory_pool/spill_arbiter.rs"
}

fn spill_data_pool_charge_sites(tokens: &[Token<'_>]) -> Vec<usize> {
    let imports = Imports::collect(tokens);
    let mut sites = Vec::new();
    for (index, token) in tokens.iter().enumerate() {
        if starts_with(&tokens[index + 1..], &[":", ":", "new"])
            && call_open(tokens, index + 4).is_some()
            && (token.text == "IoMemoryCharge"
                || imports
                    .expand(&[token.text])
                    .iter()
                    .any(|path| path.last() == Some(&"IoMemoryCharge")))
        {
            sites.push(token.offset);
        }
    }
    sites
}

pub fn check_spill_isolation(path: &str, source: &str, tokens: &[Token<'_>]) -> Result<(), String> {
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

    let sites = spill_data_pool_charge_sites(tokens);
    SPILL_DATA_POOL_CHARGES.check_sites(path, source, &sites)
}
