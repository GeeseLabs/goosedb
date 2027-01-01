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

use goose_parser::Kind;
use goose_parser::Token;
use goose_parser::TokenCursor;

use crate::SqlError;

fn positional_index(token: Token<'_>, sql: &str) -> exn::Result<Option<usize>, SqlError> {
    let Some(digits) = token
        .text
        .strip_prefix('$')
        .filter(|s| token.kind == Kind::Parameter && s.bytes().all(|b| b.is_ascii_digit()))
    else {
        return Ok(None);
    };
    let index = digits.parse().map_err(|_| {
        SqlError::invalid_sql("Positional parameter index is out of range").at(sql, token.span)
    })?;
    if index == 0 {
        exn::bail!(SqlError::invalid_sql("Positional parameters start at $1").at(sql, token.span));
    }
    Ok(Some(index))
}

pub fn max_positional_parameter(sql: &str) -> exn::Result<usize, SqlError> {
    let mut max = 0;
    for token in TokenCursor::new(sql) {
        let token = token.map_err(SqlError::from_parse)?;
        max = max.max(positional_index(token, sql)?.unwrap_or(0));
    }
    Ok(max)
}

pub fn bind_positional_literals(
    sql: &str,
    mut literal: impl FnMut(usize) -> exn::Result<String, SqlError>,
) -> exn::Result<String, SqlError> {
    Ok(rewrite(sql, |token| {
        Ok(match positional_index(token, sql)? {
            Some(index) => Some((token.span.end, literal(index)?)),
            None => None,
        })
    })?
    .sql
    .into_owned())
}

#[derive(Debug)]
pub struct BoundSql<'a> {
    pub sql: std::borrow::Cow<'a, str>,
    edits: Vec<(crate::SourceSpan, crate::SourceSpan)>,
}

impl<'a> BoundSql<'a> {
    pub fn borrowed(sql: &'a str) -> Self {
        Self {
            sql: sql.into(),
            edits: Vec::new(),
        }
    }

    /// Each trimmed statement and its byte offset in the parameter-expanded script.
    pub fn statements(&self) -> Vec<(usize, &str)> {
        crate::split_sql_statement_ranges(&self.sql)
            .into_iter()
            .map(|range| {
                let raw = &self.sql[range.clone()];
                let offset = range.start + raw.len() - raw.trim_start().len();
                (offset, raw.trim())
            })
            .collect()
    }

    pub fn original_span(&self, span: crate::SourceSpan) -> crate::SourceSpan {
        let boundary = |pos, end| {
            let mut from = 0;
            let mut to = 0;
            for &(generated, original) in &self.edits {
                if pos <= generated.start {
                    break;
                }
                if pos < generated.end {
                    return if end { original.end } else { original.start };
                }
                from = generated.end;
                to = original.end;
            }
            to + (pos - from)
        };
        crate::SourceSpan {
            start: boundary(span.start, false),
            end: boundary(span.end, true),
        }
    }
}

pub fn bind_named_literals_mapped(
    sql: &str,
    mut literal: impl FnMut(&str) -> exn::Result<String, SqlError>,
) -> exn::Result<BoundSql<'_>, SqlError> {
    rewrite(sql, |t| {
        if t.kind != Kind::Parameter {
            return Ok(None);
        }
        let name = &t.text[1..];
        let end = t.span.end;
        if !name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Ok(None);
        }
        let value = literal(name).map_err(|err| {
            let diagnostic = (*err).clone().at(
                sql,
                crate::SourceSpan {
                    start: t.span.start,
                    end,
                },
            );
            err.raise(diagnostic)
        })?;
        Ok(Some((end, value)))
    })
}

/// Tracks whether the current top-level statement starts with
/// `CREATE [OR REPLACE] [TEMP | TEMPORARY] VIEW` in a single token pass.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ViewHeaderState {
    Start,
    AfterCreate,
    AfterOr,
    AfterReplace,
    AfterTemp,
    CreateView,
    Other,
}

impl ViewHeaderState {
    fn advance(self, token: Token<'_>) -> Self {
        match (self, token.kind) {
            (Self::CreateView | Self::Other, _) => self,
            (Self::Start, Kind::Word) if token.text.eq_ignore_ascii_case("create") => {
                Self::AfterCreate
            }
            (Self::AfterCreate, Kind::Word) if token.text.eq_ignore_ascii_case("or") => {
                Self::AfterOr
            }
            (Self::AfterCreate | Self::AfterReplace, Kind::Word)
                if token.text.eq_ignore_ascii_case("temp")
                    || token.text.eq_ignore_ascii_case("temporary") =>
            {
                Self::AfterTemp
            }
            (Self::AfterCreate | Self::AfterReplace | Self::AfterTemp, Kind::Word)
                if token.text.eq_ignore_ascii_case("view") =>
            {
                Self::CreateView
            }
            (Self::AfterOr, Kind::Word) if token.text.eq_ignore_ascii_case("replace") => {
                Self::AfterReplace
            }
            _ => Self::Other,
        }
    }
}

fn rewrite<'a>(
    sql: &'a str,
    mut replacement: impl FnMut(Token<'a>) -> exn::Result<Option<(usize, String)>, SqlError>,
) -> exn::Result<BoundSql<'a>, SqlError> {
    let mut edits = Vec::new();
    let mut output = String::new();
    let mut copied = 0;
    let mut header = ViewHeaderState::Start;
    let mut paren_depth = 0usize;
    let mut stmt_has_edit = false;
    for token in TokenCursor::new(sql) {
        let token = token.map_err(SqlError::from_parse)?;
        if token.kind == Kind::Trivia {
            continue;
        }
        if token.kind == Kind::Symbol {
            match token.text {
                "(" => paren_depth += 1,
                ")" => paren_depth = paren_depth.saturating_sub(1),
                ";" if paren_depth == 0 => {
                    if header == ViewHeaderState::CreateView && stmt_has_edit {
                        exn::bail!(SqlError::invalid_sql(
                            "View definitions cannot contain parameters"
                        ));
                    }
                    header = ViewHeaderState::Start;
                    stmt_has_edit = false;
                    continue;
                }
                _ => {}
            }
        }
        header = header.advance(token);
        if let Some((end, literal)) = replacement(token)? {
            stmt_has_edit = true;
            if header == ViewHeaderState::CreateView {
                exn::bail!(SqlError::invalid_sql(
                    "View definitions cannot contain parameters"
                ));
            }
            output.push_str(&sql[copied..token.span.start]);
            let start = output.len();
            output.push(' ');
            output.push_str(&literal);
            output.push(' ');
            edits.push((
                crate::SourceSpan {
                    start,
                    end: output.len(),
                },
                crate::SourceSpan {
                    start: token.span.start,
                    end,
                },
            ));
            copied = end;
        }
    }
    if header == ViewHeaderState::CreateView && stmt_has_edit {
        exn::bail!(SqlError::invalid_sql(
            "View definitions cannot contain parameters"
        ));
    }
    if edits.is_empty() {
        return Ok(BoundSql::borrowed(sql));
    }
    output.push_str(&sql[copied..]);
    Ok(BoundSql {
        sql: output.into(),
        edits,
    })
}
