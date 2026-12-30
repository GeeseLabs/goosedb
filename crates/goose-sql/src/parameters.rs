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
use goose_parser::lex;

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
        SqlError::invalid_sql("Positional parameter index is out of range")
            .at(sql, crate::syntax::from_parser_span(token.span))
    })?;
    if index == 0 {
        exn::bail!(
            SqlError::invalid_sql("Positional parameters start at $1")
                .at(sql, crate::syntax::from_parser_span(token.span))
        );
    }
    Ok(Some(index))
}

pub fn max_positional_parameter(sql: &str) -> exn::Result<usize, SqlError> {
    let mut max = 0;
    for token in lex(sql).map_err(SqlError::from_parse)? {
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

fn rewrite<'a>(
    sql: &'a str,
    mut replacement: impl FnMut(Token<'a>) -> exn::Result<Option<(usize, String)>, SqlError>,
) -> exn::Result<BoundSql<'a>, SqlError> {
    let mut edits = Vec::new();
    let mut output = String::new();
    let mut copied = 0;
    for token in lex(sql).map_err(SqlError::from_parse)? {
        if let Some((end, literal)) = replacement(token)? {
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
    if edits.is_empty() {
        return Ok(BoundSql::borrowed(sql));
    }
    // A client-side literal substitution must obey the same view rule as SqlBinder.
    for range in crate::split_sql_statement_ranges(sql) {
        if !crate::binder::first_word(&sql[range.clone()]).eq_ignore_ascii_case("create") {
            continue;
        }
        let index = edits.partition_point(|(_, span)| span.start < range.start);
        if edits
            .get(index)
            .is_some_and(|(_, span)| span.start < range.end)
            && matches!(
                crate::syntax::parse(&sql[range]),
                Ok(crate::syntax::ast::Statement::CreateView(_))
            )
        {
            exn::bail!(SqlError::invalid_sql(
                "View definitions cannot contain parameters"
            ));
        }
    }
    output.push_str(&sql[copied..]);
    Ok(BoundSql {
        sql: output.into(),
        edits,
    })
}
