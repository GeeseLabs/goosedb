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

//! Dotted-identifier parsing, SQL quoting, path expansion, and wildcard table matching.

use std::borrow::Cow;
use std::path::PathBuf;

use crate::error::CliError;

/// Safely double-quotes a SQL identifier, escaping embedded `"` as `""`.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Safely single-quotes a SQL string literal, escaping embedded `'` as `''`.
pub(crate) fn quote_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Only engine reader names may be interpolated as functions.
pub(crate) fn file_relation(path: &str, reader: Option<&'static str>) -> String {
    let literal = quote_string_literal(path);
    match reader {
        Some(function) => format!("{function}({literal})"),
        None => literal,
    }
}

pub(crate) struct DottedSegment {
    pub(crate) text: String,
    pub(crate) was_quoted: bool,
}

/// Parses a dotted SQL identifier into segments while honoring `"..."` quotes and `""` escapes.
/// Returns `None` when a double-quoted segment is unclosed, a quote appears mid-segment, or
/// non-whitespace characters follow a closing quote before the next `.`.
pub(crate) fn parse_dotted_segments(value: &str) -> Option<Vec<DottedSegment>> {
    let mut parts = Vec::new();
    let mut chars = value.chars().peekable();
    loop {
        while chars.peek().is_some_and(|ch| ch.is_whitespace()) {
            chars.next();
        }
        if chars.peek() == Some(&'"') {
            chars.next();
            let mut text = String::new();
            let mut closed = false;
            while let Some(ch) = chars.next() {
                if ch == '"' {
                    if chars.next_if_eq(&'"').is_some() {
                        text.push('"');
                    } else {
                        closed = true;
                        break;
                    }
                } else {
                    text.push(ch);
                }
            }
            if !closed {
                return None;
            }
            while chars.peek().is_some_and(|ch| ch.is_whitespace()) {
                chars.next();
            }
            parts.push(DottedSegment {
                text,
                was_quoted: true,
            });
            match chars.next() {
                None => return Some(parts),
                Some('.') => continue,
                Some(_) => return None,
            }
        } else {
            let mut text = String::new();
            let mut saw_dot = false;
            for ch in chars.by_ref() {
                match ch {
                    '"' => return None,
                    '.' => {
                        saw_dot = true;
                        break;
                    }
                    _ => text.push(ch),
                }
            }
            let trimmed = text.trim_end().to_owned();
            parts.push(DottedSegment {
                text: trimmed,
                was_quoted: false,
            });
            if !saw_dot {
                return Some(parts);
            }
        }
    }
}

/// Splits a dotted identifier at its first unquoted `.`, returning `(head, tail)`.
pub(crate) fn split_dotted_first(name: &str) -> (&str, Option<&str>) {
    let mut in_quotes = false;
    let bytes = name.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'"' => {
                if in_quotes && bytes.get(i + 1) == Some(&b'"') {
                    i += 2;
                    continue;
                }
                in_quotes = !in_quotes;
            }
            b'.' if !in_quotes => return (&name[..i], Some(&name[i + 1..])),
            _ => {}
        }
        i += 1;
    }
    (name, None)
}

/// Splits a dotted qualified identifier into raw (quote-preserving) non-empty segments.
pub(crate) fn split_qualified(name: &str) -> Vec<String> {
    let mut parts = Vec::new();
    let mut rest = name;
    loop {
        let (head, tail) = split_dotted_first(rest);
        if !head.is_empty() {
            parts.push(head.to_owned());
        }
        match tail {
            Some(next) => rest = next,
            None => return parts,
        }
    }
}

pub(crate) fn unquote(value: &str) -> &str {
    for quote in ['\'', '"'] {
        if let Some(inner) = value
            .strip_prefix(quote)
            .and_then(|v| v.strip_suffix(quote))
        {
            return inner;
        }
    }
    value
}

pub(crate) fn expand_path(value: &str) -> PathBuf {
    let inner = unquote(value);
    let quote = (inner.len() != value.len()).then(|| value.chars().next().unwrap());
    resolve_path(&unescape_path(inner, quote))
}

pub(crate) fn unescape_path(value: &str, quote: Option<char>) -> Cow<'_, str> {
    match quote {
        Some(quote) if value.contains(quote) => {
            Cow::Owned(value.replace(&format!("{quote}{quote}"), &quote.to_string()))
        }
        _ => Cow::Borrowed(value),
    }
}

pub(crate) fn resolve_path(value: &str) -> PathBuf {
    if let Some(home) = goose_ir::GlobalContext::current().home_dir() {
        if value == "~" {
            return home;
        }
        if let Some(relative) = value.strip_prefix("~/") {
            return home.join(relative);
        }
    }
    PathBuf::from(value)
}

fn single_quoted_path_literal(value: &str) -> Option<String> {
    let trimmed = value.trim();
    let inner = trimmed.strip_prefix('\'')?.strip_suffix('\'')?;
    if inner.is_empty() {
        return None;
    }
    let mut chars = inner.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\'' {
            chars.next_if_eq(&'\'')?;
        }
    }
    Some(trimmed.to_owned())
}

fn is_local_data_file(value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.contains(['"', '\'']) {
        return false;
    }
    crate::dataset::format_name(trimmed).is_some() && std::path::Path::new(trimmed).is_file()
}

/// Formats a `.use <catalog[.namespace]>` target for SQL `USE`, folding unquoted ASCII
/// identifiers to lowercase while preserving explicit double-quoted identifiers.
pub(crate) fn format_use_target(value: &str) -> exn::Result<String, CliError> {
    let invalid = || {
        CliError::invalid_arg(
            "Expected a catalog or catalog.namespace target with nonempty segments",
        )
    };
    let raw_parts = parse_dotted_segments(value.trim()).ok_or_else(invalid)?;
    if raw_parts.len() > 2 {
        return Err(invalid().into());
    }
    let mut parts = Vec::with_capacity(raw_parts.len());
    for seg in raw_parts {
        let text = if seg.was_quoted {
            seg.text
        } else {
            seg.text.trim().to_ascii_lowercase()
        };
        if text.is_empty() {
            return Err(invalid().into());
        }
        parts.push((text, seg.was_quoted));
    }
    let is_simple_ident = |s: &str| {
        let mut bytes = s.bytes();
        bytes
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
            && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    };
    Ok(parts
        .into_iter()
        .map(|(seg, explicit_quote)| {
            if !explicit_quote && is_simple_ident(&seg) {
                seg
            } else {
                quote_ident(&seg)
            }
        })
        .collect::<Vec<_>>()
        .join("."))
}

/// Quotes a table or catalog.namespace.table identifier (or preserves a quoted file path).
pub(crate) fn quote_table(value: &str) -> exn::Result<String, CliError> {
    if let Some(literal) = single_quoted_path_literal(value) {
        return Ok(literal);
    }
    if is_local_data_file(value) {
        return Ok(quote_string_literal(value.trim()));
    }
    quote_sql_identifier(value)
}

/// Quotes each segment of a possibly qualified table name. A name never stands for a file, and a
/// double-quoted segment keeps its spaces.
pub fn quote_sql_identifier(value: &str) -> exn::Result<String, CliError> {
    let segments = parse_dotted_segments(value.trim()).ok_or_else(|| {
        CliError::invalid_arg("Expected a table name with nonempty identifier segments")
    })?;
    quote_qualified(&segments)
}

pub(crate) fn quote_qualified(parts: &[DottedSegment]) -> exn::Result<String, CliError> {
    if parts.is_empty() {
        exn::bail!(CliError::invalid_arg(
            "Expected a table name with nonempty identifier segments"
        ));
    }
    let mut formatted = Vec::with_capacity(parts.len());
    for seg in parts {
        let name = if seg.was_quoted {
            seg.text.as_str()
        } else {
            seg.text.trim()
        };
        if name.is_empty() {
            exn::bail!(CliError::invalid_arg(
                "Expected a table name with nonempty identifier segments"
            ));
        }
        formatted.push(quote_ident(name));
    }
    Ok(formatted.join("."))
}

/// Wildcard table filter matching (`*`, `%`, `?`, `_`).
pub fn table_matches(table: &str, pattern: &str) -> bool {
    let pattern = pattern.to_lowercase();
    let table = table.to_lowercase();
    if !pattern.contains(['*', '%', '?']) {
        return table.contains(&pattern);
    }
    let sql_wildcard = pattern.contains('%');
    let table: Vec<char> = table.chars().collect();
    let mut matches = vec![false; table.len() + 1];
    matches[0] = true;
    for ch in pattern.chars() {
        if matches!(ch, '*' | '%') {
            for i in 1..matches.len() {
                matches[i] |= matches[i - 1];
            }
        } else {
            for i in (1..matches.len()).rev() {
                matches[i] = matches[i - 1]
                    && (ch == '?' || (sql_wildcard && ch == '_') || ch == table[i - 1]);
            }
            matches[0] = false;
        }
    }
    matches[table.len()]
}
