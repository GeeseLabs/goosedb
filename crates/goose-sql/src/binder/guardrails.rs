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

use crate::error::SqlError;
use crate::syntax::ast::Query;
use crate::syntax::ast::SetExpr;
use crate::syntax::ast::Statement;
pub fn validate_read_only_sql(sql: &str) -> exn::Result<(), SqlError> {
    use super::sample_options::BoundSampleCall;
    let diagnostic = |err: exn::Exn<SqlError>| {
        let mut d = (*err).clone();
        d.locate(sql);
        d.message = format!("Read-only guardrail: {}", d.message);
        err.raise(d)
    };
    let statement = crate::syntax::parser::parse(sql).map_err(diagnostic)?;
    let allowed = match statement {
        Statement::ShowViews
        | Statement::ShowTables
        | Statement::Describe(_)
        | Statement::DescribeLocation(_) => true,
        Statement::Sample(call) if call.procedure.writes_tables() => exn::bail!(
            SqlError::invalid_sql("Read-only guardrail: sample loads write tables")
        ),
        Statement::Sample(call) => {
            super::sample_options::bind_sample_call(&call).map_err(diagnostic)?;
            true
        }
        Statement::Catalog(c) => {
            if !super::catalog::bind_catalog_command(*c)
                .map_err(diagnostic)?
                .allowed_read_only()
            {
                exn::bail!(SqlError::invalid_sql(
                    "Read-only guardrail: session operation cannot be applied"
                ));
            }
            true
        }
        Statement::Exploratory(p) => is_read_only_query(p.0.input()),
        Statement::Query(q) => is_read_only_query(&q),
        Statement::Explain {
            statement, options, ..
        } => {
            if !options.analyze {
                true
            } else {
                match *statement {
                    Statement::Query(q) => is_read_only_query(&q),
                    Statement::Sample(call) => {
                        matches!(
                            super::sample_options::bind_sample_call(&call).map_err(diagnostic)?,
                            BoundSampleCall::Query(_)
                        )
                    }
                    Statement::Exploratory(p) => is_read_only_query(p.0.input()),
                    _ => false,
                }
            }
        }
        _ => false,
    };
    if !allowed {
        exn::bail!(SqlError::invalid_sql(
            "Read-only guardrail: expected a query without writes or locks"
        ));
    }
    Ok(())
}

#[stacksafe::stacksafe]
pub(super) fn is_read_only_query(query: &Query) -> bool {
    query.with.as_ref().is_none_or(|with| {
        with.cte_tables
            .iter()
            .all(|cte| is_read_only_query(&cte.query))
    }) && is_read_only_set_expr(&query.body)
}

#[stacksafe::stacksafe]
fn is_read_only_set_expr(expr: &SetExpr) -> bool {
    match expr {
        SetExpr::Select(_) => true,
        SetExpr::Values(_) => true,
        SetExpr::Query(query) => is_read_only_query(query),
        SetExpr::SetOperation { left, right, .. } => {
            is_read_only_set_expr(left) && is_read_only_set_expr(right)
        }
    }
}

/// Returns true when a write-classified SQL statement produces tabular output rows (such as
/// `EXPLAIN ANALYZE <DML>` or `OPTIMIZE TABLE`) that protocol adapters like PGWire should stream
/// as a `RowDescription` + `DataRow` result set rather than discarding.
pub fn sql_write_returns_rows(sql: &str) -> bool {
    let Ok(stmt) = crate::syntax::parser::parse(sql) else {
        return false;
    };
    matches!(stmt, Statement::Explain { .. })
        || matches!(
            stmt,
            Statement::Catalog(c) if matches!(c.as_ref(), goose_parser::catalog::CatalogCommand::Optimize { .. })
        )
}

/// One-based indexes of positional `$N` parameters appearing directly after `LIMIT` or `OFFSET`,
/// derived from the SQL lexer so comments and string literals are never misclassified.
pub fn row_count_parameters(sql: &str) -> Vec<usize> {
    let Ok(tokens) = goose_parser::lex(sql) else {
        return Vec::new();
    };
    let significant: Vec<_> = tokens
        .into_iter()
        .filter(|tok| tok.kind != goose_parser::Kind::Trivia)
        .collect();
    significant
        .windows(2)
        .filter(|pair| {
            pair[0].kind == goose_parser::Kind::Word
                && ["LIMIT", "OFFSET"]
                    .iter()
                    .any(|kw| pair[0].text.eq_ignore_ascii_case(kw))
                && pair[1].kind == goose_parser::Kind::Parameter
        })
        .filter_map(|pair| pair[1].text.strip_prefix('$')?.parse::<usize>().ok())
        .collect()
}
