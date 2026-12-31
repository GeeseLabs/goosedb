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

pub(crate) struct DottedSegment {
    pub(crate) text: String,
    pub(crate) was_quoted: bool,
}

impl AsRef<str> for DottedSegment {
    fn as_ref(&self) -> &str {
        if self.was_quoted {
            &self.text
        } else {
            self.text.trim()
        }
    }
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

pub(crate) fn expand_path(ctx: &goose_ir::GlobalContext, value: &str) -> PathBuf {
    let inner = unquote(value);
    let quote = (inner.len() != value.len()).then(|| value.chars().next().unwrap());
    resolve_path(ctx, &unescape_path(inner, quote))
}

pub(crate) fn unescape_path(value: &str, quote: Option<char>) -> Cow<'_, str> {
    match quote {
        Some(quote) if value.contains(quote) => {
            Cow::Owned(value.replace(&format!("{quote}{quote}"), &quote.to_string()))
        }
        _ => Cow::Borrowed(value),
    }
}

pub(crate) fn resolve_path(ctx: &goose_ir::GlobalContext, value: &str) -> PathBuf {
    if let Some(home) = ctx.home_dir() {
        if value == "~" {
            return home;
        }
        if let Some(relative) = value.strip_prefix("~/") {
            return home.join(relative);
        }
    }
    PathBuf::from(value)
}

pub(crate) fn quote_qualified(parts: &[impl AsRef<str>]) -> exn::Result<String, CliError> {
    if parts.is_empty() {
        exn::bail!(CliError::invalid_arg(
            "Expected a table name with nonempty identifier segments"
        ));
    }
    let mut formatted = Vec::with_capacity(parts.len());
    for seg in parts {
        let name = seg.as_ref();
        if name.is_empty() {
            exn::bail!(CliError::invalid_arg(
                "Expected a table name with nonempty identifier segments"
            ));
        }
        formatted.push(quote_ident(name));
    }
    Ok(formatted.join("."))
}
