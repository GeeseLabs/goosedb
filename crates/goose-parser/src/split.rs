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

//! SQL statement framing for scripts and interactive sessions.

use std::ops::Range;

use crate::lexer::Kind;
use crate::lexer::RawToken;
use crate::lexer::TokenCursor;

pub fn split_sql_statements(script: &str) -> Vec<String> {
    split_sql_prefix(script, true).0
}

/// The trailing offset retains unfinished SQL when reading a script line by line.
pub fn split_sql_prefix(script: &str, eof: bool) -> (Vec<String>, usize) {
    let (ranges, offset) = split_prefix_ranges(script, eof);
    let statements = ranges
        .into_iter()
        .map(|range| script[range].trim().to_owned())
        .collect();
    (statements, offset)
}

/// Byte ranges of complete SQL statements in the original input.
pub fn split_sql_statement_ranges(script: &str) -> Vec<Range<usize>> {
    split_prefix_ranges(script, true).0
}

fn split_prefix_ranges(script: &str, eof: bool) -> (Vec<Range<usize>>, usize) {
    let mut cursor = TokenCursor::new(script);
    let mut statements = Vec::new();
    let mut start = 0;
    let mut has_sql = false;
    let mut open_block_comment = false;
    let mut open_line_comment = false;

    while let Some(step) = cursor.next_raw() {
        match step {
            RawToken::Whitespace(_) | RawToken::BlockComment(_) => {
                open_line_comment = false;
            }
            RawToken::LineComment { terminated, .. } => {
                open_line_comment = !terminated;
            }
            RawToken::UnterminatedBlockComment(_) => {
                open_block_comment = true;
                open_line_comment = false;
                break;
            }
            RawToken::Token(tok) if tok.kind == Kind::Symbol && tok.text == ";" => {
                if has_sql {
                    statements.push(start..tok.span.start);
                }
                has_sql = false;
                open_line_comment = false;
                start = tok.span.end;
            }
            RawToken::Token(_)
            | RawToken::UnterminatedQuoted { .. }
            | RawToken::InvalidEscape { .. }
            | RawToken::InvalidHex { .. }
            | RawToken::GluedNumber { .. }
            | RawToken::InvalidToken { .. } => {
                has_sql = true;
                open_line_comment = false;
            }
        }
    }
    if eof && (has_sql || open_block_comment) {
        statements.push(start..script.len());
    }
    if !has_sql && !open_block_comment && !open_line_comment {
        start = script.len();
    }
    (statements, start)
}

/// Removes whitespace and complete leading comments before protocol keyword dispatch.
pub fn strip_leading_sql_comments(sql: &str) -> &str {
    let mut cursor = TokenCursor::new(sql);
    while let Some(step) = cursor.next_raw() {
        match step {
            RawToken::Whitespace(_) | RawToken::LineComment { .. } | RawToken::BlockComment(_) => {}
            RawToken::UnterminatedBlockComment(span)
            | RawToken::UnterminatedQuoted { span, .. }
            | RawToken::GluedNumber { span }
            | RawToken::InvalidToken { span } => return &sql[span.start..],
            RawToken::InvalidEscape { start } | RawToken::InvalidHex { start } => {
                return &sql[start..];
            }
            RawToken::Token(tok) => return &sql[tok.span.start..],
        }
    }
    ""
}
