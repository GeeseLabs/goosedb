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

//! Single-pass SQL and meta-command boundary scanner for the interactive REPL.
//!
//! Handles single-quoted strings (`''` escapes), `E'...'` strings (backslash escapes),
//! double-quoted and backtick-quoted identifiers (doubled-quote escapes), dollar-quoted strings
//! (`$$...$$` and `$tag$...$tag$`), `--` line comments, nested `/* ... */` block comments,
//! trailing `;`, and `\G` expanded-card terminators.

use std::ops::Range;

use crate::repl::registry;

/// Parsed statement boundary returned by [`split_statements`].
#[cfg(feature = "test-utils")]
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatementSlice {
    pub range: Range<usize>,
    pub expanded: bool,
}

/// Statement item extracted from interactive TUI workbench input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkbenchStatement<'a> {
    pub range: Option<Range<usize>>,
    pub sql: &'a str,
    pub is_declaration: bool,
    pub expanded: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ScanState<'a> {
    Normal,
    /// Text up to this quote byte, which stands for itself when doubled.
    Quoted(u8),
    /// An `E'...'` string, where a backslash also escapes the quote.
    EscapeString,
    LineComment,
    BlockComment(usize),
    DollarQuote(&'a str),
}

pub(crate) enum ScanEvent {
    Semicolon(usize),
    Expanded(usize),
}

pub(crate) struct SqlScanner<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pub(crate) pos: usize,
    state: ScanState<'a>,
}

impl<'a> SqlScanner<'a> {
    pub(crate) fn new(input: &'a str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            state: ScanState::Normal,
        }
    }

    /// Advances until the next top-level `;` or `\G` terminator, or EOF.
    pub(crate) fn next_terminator(&mut self) -> Option<ScanEvent> {
        while self.pos < self.bytes.len() {
            if let Some(ev) = self.step_one() {
                return Some(ev);
            }
        }
        None
    }

    fn step_one(&mut self) -> Option<ScanEvent> {
        let i = self.pos;
        match self.state {
            ScanState::Normal => match self.bytes[i] {
                quote @ (b'\'' | b'"' | b'`') => {
                    self.state = ScanState::Quoted(quote);
                    self.pos += 1;
                }
                b'e' | b'E' if self.bytes.get(i + 1) == Some(&b'\'') => {
                    self.state = ScanState::EscapeString;
                    self.pos += 2;
                }
                // Consume a word whole using Unicode identifier rules so non-ASCII whitespace
                // (e.g. `\u{00A0}`) stays a separator and an `e` or `$` inside a word cannot
                // open another literal.
                _ if self.starts_word(i) => {
                    while let Some(ch) = self.input[self.pos..].chars().next() {
                        if ch.is_alphanumeric() || ch == '_' || ch == '$' {
                            self.pos += ch.len_utf8();
                        } else {
                            break;
                        }
                    }
                }
                b'-' if self.bytes.get(i + 1) == Some(&b'-') => {
                    self.state = ScanState::LineComment;
                    self.pos += 2;
                }
                b'/' if self.bytes.get(i + 1) == Some(&b'*') => {
                    self.state = ScanState::BlockComment(1);
                    self.pos += 2;
                }
                b'$' => {
                    if let Some((tag, next)) = match_dollar_tag(self.input, i) {
                        self.state = ScanState::DollarQuote(tag);
                        self.pos = next;
                    } else {
                        // Consume a `$name` / `$1` parameter token whole so `$e'...'` cannot
                        // trigger an `E'...'` escape string.
                        self.pos += 1;
                        while let Some(ch) = self.input[self.pos..].chars().next() {
                            if ch.is_alphanumeric() || ch == '_' {
                                self.pos += ch.len_utf8();
                            } else {
                                break;
                            }
                        }
                    }
                }
                b';' => {
                    self.pos += 1;
                    return Some(ScanEvent::Semicolon(i));
                }
                b'\\' if self.bytes.get(i + 1) == Some(&b'G') => {
                    self.pos += 2;
                    return Some(ScanEvent::Expanded(i));
                }
                _ => {
                    let step = self.input[i..].chars().next().map_or(1, char::len_utf8);
                    self.pos += step;
                }
            },
            ScanState::Quoted(quote) => self.advance_quoted(quote),
            ScanState::EscapeString if self.bytes[i] == b'\\' => {
                self.pos = i + 1;
                if let Some(ch) = self.input[self.pos..].chars().next() {
                    self.pos += ch.len_utf8();
                }
            }
            ScanState::EscapeString => self.advance_quoted(b'\''),
            ScanState::LineComment => {
                if self.bytes[i] == b'\n' || self.bytes[i] == b'\r' {
                    self.state = ScanState::Normal;
                }
                self.pos += 1;
            }
            ScanState::BlockComment(depth) => {
                if self.bytes[i] == b'/' && self.bytes.get(i + 1) == Some(&b'*') {
                    self.state = ScanState::BlockComment(depth + 1);
                    self.pos += 2;
                } else if self.bytes[i] == b'*' && self.bytes.get(i + 1) == Some(&b'/') {
                    self.state = if depth == 1 {
                        ScanState::Normal
                    } else {
                        ScanState::BlockComment(depth - 1)
                    };
                    self.pos += 2;
                } else {
                    self.pos += 1;
                }
            }
            ScanState::DollarQuote(tag) => {
                if self.bytes[i..].starts_with(tag.as_bytes()) {
                    self.pos += tag.len();
                    self.state = ScanState::Normal;
                } else {
                    self.pos += 1;
                }
            }
        }
        None
    }

    fn starts_word(&self, pos: usize) -> bool {
        self.input[pos..]
            .chars()
            .next()
            .is_some_and(|ch| ch.is_alphanumeric() || ch == '_')
    }

    fn advance_quoted(&mut self, quote: u8) {
        if self.bytes[self.pos] == quote {
            if self.bytes.get(self.pos + 1) == Some(&quote) {
                self.pos += 2;
            } else {
                self.state = ScanState::Normal;
                self.pos += 1;
            }
        } else {
            self.pos += 1;
        }
    }
}

/// Attempts to parse a dollar-quote delimiter starting at `input.as_bytes()[pos] == b'$'`,
/// matching `goose-parser`'s Unicode tag rules without slicing past EOF.
fn match_dollar_tag(input: &str, pos: usize) -> Option<(&str, usize)> {
    if input.as_bytes().get(pos) != Some(&b'$') {
        return None;
    }
    let rest = input.get(pos + 1..)?;
    if rest.starts_with('$') {
        return Some((&input[pos..pos + 2], pos + 2));
    }
    let mut chars = rest.char_indices();
    let (_, first) = chars.next()?;
    if !(first.is_alphabetic() || first == '_') {
        return None;
    }
    for (rel, ch) in chars {
        if ch == '$' {
            let end = pos + 1 + rel + 1;
            return Some((&input[pos..end], end));
        }
        if !(ch.is_alphanumeric() || ch == '_') {
            return None;
        }
    }
    None
}

/// Strips leading whitespace, `--` line comments (terminated by `\n` or `\r`), and nested
/// `/* ... */` block comments. Returns `None` if an unterminated block comment is encountered.
pub(crate) fn strip_leading_ws_and_comments(input: &str) -> Option<&str> {
    let bytes = input.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                i += 1;
            }
        } else if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut depth = 1usize;
            while i < bytes.len() && depth > 0 {
                if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                    depth += 1;
                    i += 2;
                } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                    depth -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            if depth > 0 {
                return None;
            }
        } else if let Some(ch) = input[i..].chars().next()
            && ch.is_whitespace()
        {
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    Some(&input[i..])
}

/// Returns true if `input` contains only whitespace and closed SQL comments.
pub(crate) fn is_only_ws_or_comments(input: &str) -> bool {
    strip_leading_ws_and_comments(input).is_some_and(str::is_empty)
}

/// Returns true when `input` ends with an unquoted, uncommented `\G` terminator.
pub fn ends_with_expanded_terminator(input: &str) -> bool {
    let Some(body) = input.trim_end().strip_suffix("\\G") else {
        return false;
    };
    if is_only_ws_or_comments(body) {
        return false;
    }
    let mut scanner = SqlScanner::new(body);
    while scanner.next_terminator().is_some() {}
    matches!(scanner.state, ScanState::Normal)
}

/// Strips a trailing unquoted `\G` expanded-card terminator if present.
pub fn strip_expanded_terminator(sql: &str) -> (&str, bool) {
    if ends_with_expanded_terminator(sql) {
        let trimmed = sql.trim_end();
        (&trimmed[..trimmed.len() - 2], true)
    } else {
        (sql, false)
    }
}

/// Iterates lines terminated by `\r\n`, `\n`, or bare `\r` while preserving exact byte slices.
pub(crate) fn split_lines_inclusive(mut s: &str) -> impl Iterator<Item = &str> {
    std::iter::from_fn(move || {
        if s.is_empty() {
            return None;
        }
        let bytes = s.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'\n' {
                let (head, tail) = s.split_at(i + 1);
                s = tail;
                return Some(head);
            }
            if bytes[i] == b'\r' {
                let end = if bytes.get(i + 1) == Some(&b'\n') {
                    i + 2
                } else {
                    i + 1
                };
                let (head, tail) = s.split_at(end);
                s = tail;
                return Some(head);
            }
            i += 1;
        }
        let head = s;
        s = "";
        Some(head)
    })
}

/// Whether the cursor stands at the start of a line after skipping `skipped` whitespace/comments,
/// given whether it was already at a line start before skipping.
pub(crate) fn is_at_line_start_after(skipped: &str, prev: bool) -> bool {
    match skipped.rfind(['\n', '\r']) {
        Some(pos) => skipped[pos + 1..].trim().is_empty(),
        None => prev && skipped.trim().is_empty(),
    }
}

/// Whether `stmt` starts with a REPL dot/backslash command (either immediately or after leading
/// whitespace/SQL comments).
pub(crate) fn looks_like_inline_meta(stmt: &str) -> bool {
    let trimmed = stmt.trim_start();
    let first_code = strip_leading_ws_and_comments(trimmed).unwrap_or(trimmed);
    registry::is_meta(trimmed)
        || trimmed.starts_with(['.', '\\'])
        || first_code.starts_with(['.', '\\'])
}

/// Amortized O(N) newline cache for forward script scanners so repeated `#`/`//` prefixes without
/// a trailing newline cannot rescan the remaining input quadratically.
pub(crate) struct DeclarationProbe {
    next_nl: Option<usize>,
    nl_checked: bool,
}

impl DeclarationProbe {
    pub(crate) fn new() -> Self {
        Self {
            next_nl: None,
            nl_checked: false,
        }
    }

    pub(crate) fn is_declaration_at(&mut self, full: &str, mut pos: usize) -> bool {
        let bytes = full.as_bytes();
        loop {
            while pos < bytes.len() && bytes[pos].is_ascii_whitespace() {
                pos += 1;
            }
            let rest = &full[pos..];
            if !rest.starts_with('#') && !rest.starts_with("//") {
                return crate::workspace::is_declaration_keyword(rest);
            }
            if !self.nl_checked || self.next_nl.is_some_and(|nl| nl < pos) {
                self.next_nl = full[pos..].find('\n').map(|off| pos + off);
                self.nl_checked = true;
            }
            let Some(nl) = self.next_nl else {
                return false;
            };
            pos = nl + 1;
        }
    }
}

/// Returns true when the interactive buffer holds a complete meta-command or terminated SQL batch.
pub fn is_complete(input: &str) -> bool {
    let mut saw_complete_entry = false;
    let mut saw_comment_only = false;
    let mut at_line_start = true;
    let mut pos = 0usize;
    let mut decl_probe = DeclarationProbe::new();
    loop {
        let current = &input[pos..];
        let Some(stripped) = strip_leading_ws_and_comments(current) else {
            return false;
        };
        let skipped = &current[..current.len() - stripped.len()];
        if !skipped.trim().is_empty() {
            saw_comment_only = true;
        }
        at_line_start = is_at_line_start_after(skipped, at_line_start);
        pos = input.len() - stripped.len();
        if stripped.is_empty() {
            return saw_complete_entry || !saw_comment_only;
        }
        if at_line_start {
            let first_line = split_lines_inclusive(stripped).next().unwrap_or(stripped);
            let first_trimmed = first_line.trim();
            if registry::is_meta(first_trimmed) {
                pos += first_line.len();
                saw_complete_entry = true;
                at_line_start = true;
                continue;
            }
        }
        if decl_probe.is_declaration_at(input, pos) {
            let Some(end) = declaration_end(stripped) else {
                return false;
            };
            at_line_start = stripped[..end].ends_with(['\n', '\r']);
            pos += end;
            saw_complete_entry = true;
            continue;
        }
        if at_line_start && !saw_complete_entry && is_complete_single_line_command(stripped) {
            return true;
        }
        let mut scanner = SqlScanner::new(stripped);
        match scanner.next_terminator() {
            Some(_) => {
                pos += scanner.pos;
                saw_complete_entry = true;
                at_line_start = false;
            }
            None => return false,
        }
    }
}

/// Returns true for a standalone single-line `SHOW`, `DESCRIBE`/`DESC`, `SUMMARIZE`, `USE`, `SET`,
/// or `RESET` command with balanced quotes, comments, and parentheses so pressing Enter submits
/// without `;`.
fn is_complete_single_line_command(stripped: &str) -> bool {
    if stripped.contains(['\n', '\r']) {
        return false;
    }
    let Some((first, rest)) = stripped.split_once(char::is_whitespace) else {
        return false;
    };
    if !matches!(
        first.to_ascii_uppercase().as_str(),
        "SHOW" | "DESCRIBE" | "DESC" | "SUMMARIZE" | "USE" | "SET" | "RESET"
    ) {
        return false;
    }
    let Some(arg) = strip_leading_ws_and_comments(rest) else {
        return false;
    };
    if arg.is_empty() {
        return false;
    }
    let mut scanner = SqlScanner::new(stripped);
    while scanner.next_terminator().is_some() {}
    if !matches!(scanner.state, ScanState::Normal) {
        return false;
    }
    // Also ensure parentheses/brackets are balanced outside quotes/comments.
    let mut depth = 0i32;
    let mut s = SqlScanner::new(stripped);
    while s.pos < s.bytes.len() {
        let i = s.pos;
        if matches!(s.state, ScanState::Normal) {
            match s.bytes[i] {
                b'(' | b'[' => {
                    depth += 1;
                    s.pos += 1;
                    continue;
                }
                b')' | b']' => {
                    depth -= 1;
                    s.pos += 1;
                    continue;
                }
                _ => {}
            }
        }
        // Step one token via the exact same lexer rules.
        let prev = s.pos;
        let _ = s.step_one();
        if s.pos == prev {
            break;
        }
    }
    depth == 0
}

/// Keeps each session declaration distinct when several share a line with SQL.
pub fn declaration_prefix(input: &str, eof: bool) -> usize {
    declaration_end(input).unwrap_or(if eof { input.len() } else { 0 })
}

fn declaration_end(input: &str) -> Option<usize> {
    let bytes = input.as_bytes();
    let mut i = 0usize;
    // Skip leading whitespace, `#`/`//` declaration comments, and the declaration keyword (`use` /
    // `set` / `unset`) so a newline immediately after the keyword (e.g. `USE\nmemory;`) does not
    // terminate a bare keyword.
    loop {
        while i < bytes.len() && bytes[i].is_ascii_whitespace() {
            i += 1;
        }
        if bytes.get(i) == Some(&b'#')
            || (bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'/'))
        {
            while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                i += 1;
            }
            if i < bytes.len() {
                i += 1;
            }
            continue;
        }
        break;
    }
    while i < bytes.len() && bytes[i].is_ascii_alphabetic() {
        i += 1;
    }
    let mut saw_arg = false;
    let mut quote = None;
    let mut nesting = 0i32;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = quote {
            if q != b'`' && b == b'\\' {
                i += 1;
                if let Some(ch) = input[i..].chars().next() {
                    i += ch.len_utf8();
                }
            } else if b == q {
                if bytes.get(i + 1) == Some(&q) {
                    i += 2;
                } else {
                    quote = None;
                    i += 1;
                }
            } else {
                i += 1;
            }
            continue;
        }
        match b {
            b'"' | b'\'' | b'`' => {
                saw_arg = true;
                quote = Some(b);
                i += 1;
            }
            b'#' => {
                i += 1;
                while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
                if i < bytes.len() && nesting <= 0 && saw_arg {
                    let end = if bytes[i] == b'\r' && bytes.get(i + 1) == Some(&b'\n') {
                        i + 2
                    } else {
                        i + 1
                    };
                    return Some(end);
                }
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
                if i < bytes.len() && nesting <= 0 && saw_arg {
                    let end = if bytes[i] == b'\r' && bytes.get(i + 1) == Some(&b'\n') {
                        i + 2
                    } else {
                        i + 1
                    };
                    return Some(end);
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'/') => {
                i += 2;
                while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
                    i += 1;
                }
                if i < bytes.len() && nesting <= 0 && saw_arg {
                    let end = if bytes[i] == b'\r' && bytes.get(i + 1) == Some(&b'\n') {
                        i + 2
                    } else {
                        i + 1
                    };
                    return Some(end);
                }
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i += 2;
                let mut depth = 1usize;
                while i < bytes.len() && depth > 0 {
                    if bytes[i] == b'/' && bytes.get(i + 1) == Some(&b'*') {
                        depth += 1;
                        i += 2;
                    } else if bytes[i] == b'*' && bytes.get(i + 1) == Some(&b'/') {
                        depth -= 1;
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
                if depth > 0 {
                    return None;
                }
            }
            b'{' | b'[' | b'(' => {
                saw_arg = true;
                nesting += 1;
                i += 1;
            }
            b'}' | b']' | b')' => {
                saw_arg = true;
                nesting -= 1;
                i += 1;
            }
            b';' if nesting <= 0 => return Some(i + 1),
            b'\n' | b'\r' if nesting <= 0 && saw_arg => {
                let end = if b == b'\r' && bytes.get(i + 1) == Some(&b'\n') {
                    i + 2
                } else {
                    i + 1
                };
                return Some(end);
            }
            _ => {
                if !b.is_ascii_whitespace() {
                    saw_arg = true;
                }
                i += 1;
            }
        }
    }
    (quote.is_none() && nesting <= 0).then_some(input.len())
}

/// Splits a multi-statement SQL script into non-empty statement slices while respecting quotes,
/// dollar-quoted strings, nested block comments, line comments, and `\G` terminators.
#[cfg(feature = "test-utils")]
pub fn split_statements(script: &str) -> Vec<StatementSlice> {
    let mut scanner = SqlScanner::new(script);
    let mut out = Vec::new();
    let mut stmt_start = 0usize;

    let push_slice = |start: usize, end: usize, expanded: bool, out: &mut Vec<StatementSlice>| {
        if !is_only_ws_or_comments(&script[start..end]) {
            out.push(StatementSlice {
                range: start..end,
                expanded,
            });
        }
    };

    while let Some(ev) = scanner.next_terminator() {
        match ev {
            ScanEvent::Semicolon(end) => {
                push_slice(stmt_start, end, false, &mut out);
                stmt_start = scanner.pos;
            }
            ScanEvent::Expanded(end) => {
                push_slice(stmt_start, end, true, &mut out);
                stmt_start = scanner.pos;
            }
        }
    }
    if stmt_start < script.len() {
        push_slice(stmt_start, script.len(), false, &mut out);
    }
    out
}

/// Splits an interactive workbench submission into workspace declarations and SQL statements using
/// the same statement boundaries as [`is_complete`].
pub fn split_workbench_statements(sql: &str) -> Vec<WorkbenchStatement<'_>> {
    let mut items = Vec::new();
    let mut offset = 0usize;
    let mut decl_probe = DeclarationProbe::new();
    while offset < sql.len() {
        let Some(stripped) = strip_leading_ws_and_comments(&sql[offset..]) else {
            let rest = sql[offset..].trim();
            if !rest.is_empty() {
                items.push(WorkbenchStatement {
                    range: Some(offset..sql.len()),
                    sql: rest,
                    is_declaration: false,
                    expanded: false,
                });
            }
            break;
        };
        if stripped.is_empty() {
            break;
        }
        let next_offset = sql.len() - stripped.len();
        if decl_probe.is_declaration_at(sql, next_offset) {
            let consumed = declaration_prefix(stripped, true);
            if consumed > 0 {
                let decl = stripped[..consumed].trim();
                if !decl.is_empty() {
                    items.push(WorkbenchStatement {
                        range: None,
                        sql: decl,
                        is_declaration: true,
                        expanded: false,
                    });
                }
                offset = next_offset + consumed;
                continue;
            }
        }
        let mut scanner = SqlScanner::new(stripped);
        let (end, next_pos, expanded) = match scanner.next_terminator() {
            Some(ScanEvent::Semicolon(end)) => (end, scanner.pos, false),
            Some(ScanEvent::Expanded(end)) => (end, scanner.pos, true),
            None => (stripped.len(), stripped.len(), false),
        };
        let abs = next_offset..next_offset + end;
        let stmt = sql[abs.clone()].trim();
        if !stmt.is_empty() {
            items.push(WorkbenchStatement {
                range: Some(abs),
                sql: stmt,
                is_declaration: false,
                expanded,
            });
        }
        offset = next_offset + next_pos;
    }
    items
}
