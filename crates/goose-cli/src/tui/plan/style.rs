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

//! Syntax styling for standard `EXPLAIN`, RBO traces, physical alternatives, attributes, and JSON.

use ratatui::style::Color;
use ratatui::text::Span;

use crate::tui::plan::split_tree_prefix;
use crate::tui::theme::Theme;

pub(crate) fn parse_section_header(raw: &str) -> Option<(&str, Option<&str>)> {
    let trimmed = raw.trim();
    let rest = trimmed.strip_prefix("== ")?;
    let end = rest.find(" ==")?;
    let title = rest[..end].trim();
    if title.is_empty() {
        return None;
    }
    let after = rest[end + 3..].trim();
    let suffix = (!after.is_empty()).then_some(after);
    Some((title, suffix))
}

pub(crate) fn section_title_color(title: &str, theme: Theme) -> Color {
    if title.starts_with("Physical Plan") {
        theme.brand_orange
    } else if title.contains("Logical Plan") {
        theme.accent
    } else if title.contains("Execution Profile") {
        theme.brand_orange
    } else {
        theme.purple
    }
}

pub(crate) fn style_standard_plan_line(raw: &str, theme: Theme) -> Vec<Span<'static>> {
    // RBO trace header: `[iter 0] Rule PredicatePushdown APPLIED:`
    if let Some(spans) = try_style_rbo_trace_line(raw, theme) {
        return spans;
    }

    let (prefix, rest) = split_tree_prefix(raw);
    let mut spans = Vec::new();
    if !prefix.is_empty() {
        spans.push(Span::styled(prefix.to_owned(), theme.muted_style()));
    }
    if rest.is_empty() {
        return spans;
    }

    // Physical alternatives line: `ordered LIMIT (retained bytes): ... -> BoundedHeap`
    if rest.contains(" -> ") && rest.contains('=') {
        push_alternatives_line(rest, theme, &mut spans);
        return spans;
    }

    // Parse operator token at the start of `rest` (e.g. `HashAggExec (Single): keys=[a]`).
    if let Some((op_name, modifier, after_colon)) = parse_operator_line(rest) {
        let op_color = operator_color(op_name, theme);
        spans.push(Span::styled(op_name.to_owned(), theme.fg_bold(op_color)));
        if let Some(mod_str) = modifier {
            spans.push(Span::raw(" "));
            spans.push(Span::styled(mod_str.to_owned(), theme.fg(theme.purple)));
        }
        if let Some(detail) = after_colon {
            spans.push(Span::styled(": ", theme.muted_style()));
            push_detail_tokens(detail, theme, &mut spans);
        }
        return spans;
    }

    // Fallback: style key=value / expressions cleanly.
    push_detail_tokens(rest, theme, &mut spans);
    spans
}

fn try_style_rbo_trace_line(raw: &str, theme: Theme) -> Option<Vec<Span<'static>>> {
    let trimmed = raw.trim_start();
    if !trimmed.starts_with("[iter ") {
        return None;
    }
    let close = trimmed.find(']')?;
    let iter_tag = &trimmed[..=close];
    let after = trimmed[close + 1..].trim();
    let mut spans = vec![Span::styled(iter_tag.to_owned(), theme.muted_style())];
    if let Some(rest) = after.strip_prefix("Rule ") {
        spans.push(Span::styled(" Rule ", theme.muted_style()));
        let mut parts = rest.split_whitespace();
        if let Some(rule_name) = parts.next() {
            spans.push(Span::styled(
                rule_name.to_owned(),
                theme.fg_bold(theme.info),
            ));
        }
        for word in parts {
            spans.push(Span::raw(" "));
            let style = if word.starts_with("APPLIED") {
                theme.fg_bold(theme.ok)
            } else {
                theme.secondary_style()
            };
            spans.push(Span::styled(word.to_owned(), style));
        }
    } else if !after.is_empty() {
        spans.push(Span::raw(" "));
        spans.push(Span::styled(after.to_owned(), theme.secondary_style()));
    }
    Some(spans)
}

fn push_alternatives_line(rest: &str, theme: Theme, out: &mut Vec<Span<'static>>) {
    let (head, body) = match rest.split_once(": ") {
        Some((h, b)) => (Some(h), b),
        None => (None, rest),
    };
    if let Some(label) = head {
        out.push(Span::styled(label.to_owned(), theme.fg_bold(theme.ink)));
        out.push(Span::styled(": ", theme.muted_style()));
    }
    if let Some((candidates, chosen)) = body.rsplit_once(" -> ") {
        push_detail_tokens(candidates, theme, out);
        out.push(Span::styled(" → ", theme.fg_bold(theme.accent)));
        out.push(Span::styled(
            chosen.trim().to_owned(),
            theme.fg_bold(theme.ok),
        ));
    } else {
        push_detail_tokens(body, theme, out);
    }
}

fn strip_colon_detail(s: &str) -> Option<&str> {
    s.strip_prefix(": ")
        .or_else(|| s.strip_prefix(':').map(str::trim_start))
}

/// Parses `<OpName>[ (<modifier>)][: <details>]` when `<OpName>` looks like a plan operator
/// (starts with an ASCII uppercase letter and contains only alphanumeric / `_` chars).
pub(crate) fn parse_operator_line(rest: &str) -> Option<(&str, Option<&str>, Option<&str>)> {
    if !rest.chars().next()?.is_ascii_uppercase() {
        return None;
    }
    let op_end = rest
        .find(|c: char| !c.is_ascii_alphanumeric() && c != '_')
        .unwrap_or(rest.len());
    let op_name = &rest[..op_end];
    let tail = &rest[op_end..];
    if tail.is_empty() {
        return Some((op_name, None, None));
    }
    if let Some(detail) = strip_colon_detail(tail) {
        return Some((op_name, None, Some(detail)));
    }
    if let Some(after_sp) = tail.strip_prefix(" (")
        && let Some(close) = after_sp.find(')')
    {
        let modifier = &tail[1..=close + 2];
        let rem = &after_sp[close + 1..];
        if rem.is_empty() {
            return Some((op_name, Some(modifier), None));
        }
        if let Some(detail) = strip_colon_detail(rem).or_else(|| rem.strip_prefix(" · ")) {
            return Some((op_name, Some(modifier), Some(detail)));
        }
    }
    if let Some(after_sp) = tail.strip_prefix(' ')
        && let Some((id_tok, detail)) = after_sp.split_once(": ")
        && id_tok
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Some((op_name, Some(id_tok), Some(detail)));
    }
    None
}

pub(crate) fn operator_color(op: &str, theme: Theme) -> Color {
    const SCAN: &[&str] = &[
        "scan",
        "values",
        "emptyrelation",
        "memory",
        "catalog",
        "read",
        "series",
    ];
    const EXCHANGE: &[&str] = &[
        "join",
        "exchange",
        "repartition",
        "broadcast",
        "shuffle",
        "coalesce",
    ];
    const COMPUTE: &[&str] = &[
        "agg",
        "sort",
        "topn",
        "window",
        "limit",
        "distinct",
        "union",
        "intersect",
        "except",
    ];
    const TRANSFORM: &[&str] = &[
        "filter", "project", "cte", "subquery", "sink", "insert", "copy", "create", "delete",
        "update",
    ];
    let lower = op.to_ascii_lowercase();
    let has = |words: &[&str]| words.iter().any(|w| lower.contains(w));
    if has(SCAN) {
        theme.ok
    } else if has(EXCHANGE) {
        theme.brand_orange
    } else if has(COMPUTE) {
        theme.warn
    } else if has(TRANSFORM) {
        theme.info
    } else {
        theme.ink
    }
}

/// Tokenizes plan attribute payloads (`keys=[a], aggs=[COUNT(*), SUM(b)]`, `fetch=10`, etc.)
/// into muted keys/punctuation, highlighted numbers/strings/keywords, and crisp identifiers.
pub(crate) fn push_detail_tokens(text: &str, theme: Theme, out: &mut Vec<Span<'static>>) {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut plain_start = 0usize;

    let flush_plain = |start: usize, end: usize, out: &mut Vec<Span<'static>>| {
        if start < end {
            out.push(Span::styled(
                text[start..end].to_owned(),
                theme.secondary_style(),
            ));
        }
    };

    while i < bytes.len() {
        let b = bytes[i];

        // Parenthesized status tags like `(satisfied)`, `(exact)`, `(violated)`
        if b == b'('
            && let Some(rel_end) = text[i..].find(')')
            && let Some(style) = match &text[i..=i + rel_end] {
                "(satisfied)" | "(exact)" => Some(theme.fg(theme.ok)),
                "(violated)" | "(exceeded)" => Some(theme.fg_bold(theme.err)),
                "(model with defaults)" => Some(theme.muted_style()),
                _ => None,
            }
        {
            flush_plain(plain_start, i, out);
            out.push(Span::styled(text[i..=i + rel_end].to_owned(), style));
            i += rel_end + 1;
            plain_start = i;
            continue;
        }

        // Quoted string literal
        if b == b'\'' || b == b'"' {
            flush_plain(plain_start, i, out);
            let end = scan_quoted(bytes, i);
            out.push(Span::styled(
                text[i..end].to_owned(),
                theme.fg(theme.syn_str),
            ));
            i = end;
            plain_start = i;
            continue;
        }

        // Structural brackets / punctuation
        if matches!(b, b'[' | b']' | b'(' | b')' | b',') {
            flush_plain(plain_start, i, out);
            out.push(Span::styled(text[i..i + 1].to_owned(), theme.muted_style()));
            i += 1;
            plain_start = i;
            continue;
        }

        // Numeric literal (optionally with unit suffix like `3840B`, `0.517`, `10%`)
        if b.is_ascii_digit()
            && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_')
        {
            flush_plain(plain_start, i, out);
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            // Attach compact unit suffix immediately following the number (`B`, `KB`, `KiB`, `ms`,
            // `%`).
            let unit_start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphabetic() || bytes[i] == b'%') {
                i += 1;
            }
            let unit = &text[unit_start..i];
            if !matches!(
                unit,
                "" | "B"
                    | "KB"
                    | "MB"
                    | "GB"
                    | "KiB"
                    | "MiB"
                    | "GiB"
                    | "ms"
                    | "us"
                    | "ns"
                    | "s"
                    | "%"
            ) {
                i = unit_start;
            }
            out.push(Span::styled(
                text[start..i].to_owned(),
                theme.fg(theme.syn_num),
            ));
            plain_start = i;
            continue;
        }

        // Identifier / key= / keyword
        if b.is_ascii_alphabetic() || b == b'_' {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
                i += 1;
            }
            let word = &text[start..i];

            // `key=` attribute label
            if i < bytes.len() && bytes[i] == b'=' && bytes.get(i + 1) != Some(&b'=') {
                flush_plain(plain_start, start, out);
                out.push(Span::styled(format!("{word}="), theme.muted_style()));
                i += 1;
                plain_start = i;
                // Highlight `bound_violations=0` specially
                if word == "bound_violations" && bytes.get(i).is_some_and(u8::is_ascii_digit) {
                    let val_start = i;
                    while i < bytes.len() && bytes[i].is_ascii_digit() {
                        i += 1;
                    }
                    let val = &text[val_start..i];
                    let style = if val == "0" {
                        theme.fg(theme.ok)
                    } else {
                        theme.fg_bold(theme.err)
                    };
                    out.push(Span::styled(val.to_owned(), style));
                    plain_start = i;
                }
                continue;
            }

            let styled = if word == "ineligible" {
                Some(theme.muted_style())
            } else if matches!(word, "NULL" | "TRUE" | "FALSE" | "true" | "false" | "None") {
                Some(theme.fg(theme.purple))
            } else if matches!(
                word,
                "AS" | "AND"
                    | "OR"
                    | "IN"
                    | "NOT"
                    | "IS"
                    | "DESC"
                    | "ASC"
                    | "NULLS"
                    | "LAST"
                    | "FIRST"
            ) {
                Some(theme.fg(theme.syn_kw))
            } else if i < bytes.len()
                && bytes[i] == b'('
                && word.chars().all(|c| c.is_ascii_uppercase() || c == '_')
            {
                // Aggregate / SQL function call like `COUNT(*)`, `SUM(b)`
                Some(theme.fg(theme.syn_fn))
            } else {
                None
            };

            if let Some(style) = styled {
                flush_plain(plain_start, start, out);
                out.push(Span::styled(word.to_owned(), style));
                plain_start = i;
            }
            continue;
        }

        // Advance one UTF-8 char
        let ch_len = text[i..].chars().next().map_or(1, char::len_utf8);
        i += ch_len;
    }

    flush_plain(plain_start, bytes.len(), out);
}

fn scan_quoted(bytes: &[u8], start: usize) -> usize {
    let quote = bytes[start];
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes[i] == b'\\' && i + 1 < bytes.len() {
            i += 2;
        } else if bytes[i] == quote {
            return i + 1;
        } else {
            i += 1;
        }
    }
    i
}

pub(crate) fn style_json_line(raw: &str, theme: Theme) -> Vec<Span<'static>> {
    let bytes = raw.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' {
            let end = scan_quoted(bytes, i);
            let style = if raw[end..].trim_start().starts_with(':') {
                theme.fg(theme.info)
            } else {
                theme.fg(theme.syn_str)
            };
            out.push(Span::styled(raw[i..end].to_owned(), style));
            i = end;
            continue;
        }
        if b.is_ascii_digit() || (b == b'-' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit)) {
            let start = i;
            i += 1;
            while i < bytes.len()
                && (bytes[i].is_ascii_digit()
                    || matches!(bytes[i], b'.' | b'e' | b'E' | b'+' | b'-'))
            {
                i += 1;
            }
            out.push(Span::styled(
                raw[start..i].to_owned(),
                theme.fg(theme.syn_num),
            ));
            continue;
        }
        if let Some(kw) = ["true", "false", "null"]
            .into_iter()
            .find(|kw| raw[i..].starts_with(kw))
        {
            out.push(Span::styled(kw, theme.fg(theme.purple)));
            i += kw.len();
            continue;
        }
        if matches!(b, b'{' | b'}' | b'[' | b']' | b':' | b',') {
            out.push(Span::styled(raw[i..i + 1].to_owned(), theme.muted_style()));
            i += 1;
            continue;
        }
        let start = i;
        while i < bytes.len() && bytes[i] == b' ' {
            i += 1;
        }
        if i == start {
            i += raw[i..].chars().next().map_or(1, char::len_utf8);
        }
        out.push(Span::raw(raw[start..i].to_owned()));
    }
    out
}
