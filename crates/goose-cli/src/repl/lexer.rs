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
//! Handles single-quoted strings (`''` escapes), double-quoted identifiers (`""` escapes),
//! dollar-quoted strings (`$$...$$` and `$tag$...$tag$`), `--` line comments, nested
//! `/* ... */` block comments, trailing `;`, and `\G` expanded-card terminators.

use std::ops::Range;

use super::registry;

/// Parsed statement boundary returned by [`split_statements`].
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
    SingleQuote,
    DoubleQuote,
    LineComment,
    BlockComment(usize),
    DollarQuote(&'a str),
}

enum ScanEvent {
    Semicolon(usize),
    Expanded(usize),
}

struct SqlScanner<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    state: ScanState<'a>,
}

impl<'a> SqlScanner<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            bytes: input.as_bytes(),
            pos: 0,
            state: ScanState::Normal,
        }
    }

    /// Advances until the next top-level `;` or `\G` terminator, or EOF.
    fn next_terminator(&mut self) -> Option<ScanEvent> {
        while self.pos < self.bytes.len() {
            let i = self.pos;
            match self.state {
                ScanState::Normal => match self.bytes[i] {
                    b'\'' => {
                        self.state = ScanState::SingleQuote;
                        self.pos += 1;
                    }
                    b'"' => {
                        self.state = ScanState::DoubleQuote;
                        self.pos += 1;
                    }
                    b'-' if self.bytes.get(i + 1) == Some(&b'-') => {
                        self.state = ScanState::LineComment;
                        self.pos += 2;
                    }
                    b'/' if self.bytes.get(i + 1) == Some(&b'*') => {
                        self.state = ScanState::BlockComment(1);
                        self.pos += 2;
                    }
                    b'$' if match_dollar_tag(self.input, i).is_some() => {
                        let (tag, next) = match_dollar_tag(self.input, i).unwrap();
                        self.state = ScanState::DollarQuote(tag);
                        self.pos = next;
                    }
                    b';' => {
                        self.pos += 1;
                        return Some(ScanEvent::Semicolon(i));
                    }
                    b'\\' if self.bytes.get(i + 1) == Some(&b'G') => {
                        self.pos += 2;
                        return Some(ScanEvent::Expanded(i));
                    }
                    _ => self.pos += 1,
                },
                ScanState::SingleQuote => self.advance_quoted(b'\''),
                ScanState::DoubleQuote => self.advance_quoted(b'"'),
                ScanState::LineComment => {
                    if self.bytes[i] == b'\n' {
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
        }
        None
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

/// Attempts to parse a dollar-quote delimiter starting at `bytes[pos] == b'$'`.
fn match_dollar_tag(input: &str, pos: usize) -> Option<(&str, usize)> {
    let bytes = input.as_bytes();
    if *bytes.get(pos)? != b'$' {
        return None;
    }
    let mut i = pos + 1;
    if bytes.get(i) == Some(&b'$') {
        return Some((&input[pos..=i], i + 1));
    }
    let first = *bytes.get(i)?;
    if !(first.is_ascii_alphabetic() || first == b'_') {
        return None;
    }
    i += 1;
    while i < bytes.len() && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_') {
        i += 1;
    }
    (bytes.get(i) == Some(&b'$')).then_some((&input[pos..=i], i + 1))
}

/// Returns true if `input` contains only whitespace and closed SQL comments.
fn is_only_ws_or_comments(input: &str) -> bool {
    let bytes = input.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
        } else if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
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
                return false;
            }
        } else {
            return false;
        }
    }
    true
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

/// Returns true when the interactive buffer holds a complete meta-command or terminated SQL batch.
pub fn is_complete(mut input: &str) -> bool {
    while crate::workspace::is_declaration(input) {
        let Some(end) = declaration_end(input) else {
            return false;
        };
        input = &input[end..];
    }
    if input.trim().is_empty()
        || registry::is_meta(input)
        || crate::tui::ai::is_ai_prompt(input)
        || ends_with_expanded_terminator(input)
    {
        return true;
    }
    let mut scanner = SqlScanner::new(input);
    let mut last_term_end = None;
    while let Some(ev) = scanner.next_terminator() {
        match ev {
            ScanEvent::Semicolon(pos) => last_term_end = Some(pos + 1),
            ScanEvent::Expanded(pos) => last_term_end = Some(pos + 2),
        }
    }
    matches!(scanner.state, ScanState::Normal | ScanState::LineComment)
        && last_term_end.is_some_and(|end| is_only_ws_or_comments(&input[end..]))
}

/// Keeps each session declaration distinct when several share a line with SQL.
pub fn declaration_prefix(input: &str, eof: bool) -> usize {
    declaration_end(input).unwrap_or(if eof { input.len() } else { 0 })
}

fn declaration_end(input: &str) -> Option<usize> {
    let mut chars = input.char_indices().peekable();
    let mut quote = None;
    let mut nesting = 0i32;
    while let Some((at, ch)) = chars.next() {
        match ch {
            '\\' if quote.is_some() => {
                chars.next();
            }
            '"' | '\'' if quote == Some(ch) => quote = None,
            '"' | '\'' if quote.is_none() => quote = Some(ch),
            '#' if quote.is_none() => {
                chars.by_ref().find(|(_, c)| *c == '\n');
            }
            '/' if quote.is_none() && chars.next_if(|(_, c)| *c == '/').is_some() => {
                chars.by_ref().find(|(_, c)| *c == '\n');
            }
            '{' | '[' | '(' if quote.is_none() => nesting += 1,
            '}' | ']' | ')' if quote.is_none() => nesting -= 1,
            ';' if quote.is_none() && nesting <= 0 => return Some(at + 1),
            _ => {}
        }
    }
    (quote.is_none() && nesting <= 0).then_some(input.len())
}

/// Splits a multi-statement SQL script into non-empty statement slices while respecting quotes,
/// dollar-quoted strings, nested block comments, line comments, and `\G` terminators.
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

/// Splits an interactive workbench submission into leading workspace declarations followed by
/// SQL statements using [`declaration_prefix`] and [`split_statements`] as the single source of
/// truth.
pub fn split_workbench_statements(sql: &str) -> Vec<WorkbenchStatement<'_>> {
    let mut items = Vec::new();
    let mut offset = 0usize;
    while crate::workspace::is_declaration(&sql[offset..]) {
        let consumed = declaration_prefix(&sql[offset..], true);
        if consumed == 0 {
            break;
        }
        let decl = sql[offset..offset + consumed].trim();
        if !decl.is_empty() {
            items.push(WorkbenchStatement {
                range: None,
                sql: decl,
                is_declaration: true,
                expanded: false,
            });
        }
        offset += consumed;
    }
    let tail = &sql[offset..];
    for slice in split_statements(tail) {
        let abs = offset + slice.range.start..offset + slice.range.end;
        let stmt = sql[abs.clone()].trim();
        if !stmt.is_empty() {
            items.push(WorkbenchStatement {
                range: Some(abs),
                sql: stmt,
                is_declaration: false,
                expanded: slice.expanded,
            });
        }
    }
    items
}
