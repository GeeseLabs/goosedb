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

use crate::binder::sample::BoundSampleCall;
use crate::binder::sample::parse_sample_call;
use crate::error::SqlError;
use crate::syntax::ast::Statement;

pub fn validate_read_only_sql(sql: &str) -> exn::Result<(), SqlError> {
    let diagnostic = |err: exn::Exn<SqlError>| {
        let mut d = (*err).clone();
        d.locate(sql);
        d.message = format!("Read-only guardrail: {}", d.message);
        err.raise(d)
    };
    let statement = crate::syntax::parse(sql).map_err(diagnostic)?;
    let allowed = match statement {
        Statement::Show(_)
        | Statement::Describe(_)
        | Statement::DescribeLocation(_)
        | Statement::DescribeQuery(_)
        | Statement::Exploratory(_)
        | Statement::Query(_) => true,
        Statement::Sample(call) if call.procedure.writes_tables() => exn::bail!(
            SqlError::invalid_sql("Read-only guardrail: sample loads write tables")
        ),
        Statement::Sample(call) => {
            parse_sample_call(&call).map_err(diagnostic)?;
            true
        }
        Statement::Catalog(c) => {
            if !crate::binder::catalog::bind_catalog_command(*c)
                .map_err(diagnostic)?
                .allowed_read_only()
            {
                exn::bail!(SqlError::invalid_sql(
                    "Read-only guardrail: session operation cannot be applied"
                ));
            }
            true
        }
        Statement::Explain { statement, .. } => match *statement {
            Statement::Query(_) | Statement::Exploratory(_) => true,
            Statement::Sample(call) => matches!(
                parse_sample_call(&call).map_err(diagnostic)?,
                BoundSampleCall::Query(_)
            ),
            _ => false,
        },
        _ => false,
    };
    if !allowed {
        exn::bail!(SqlError::invalid_sql(
            "Read-only guardrail: expected a query without writes or locks"
        ));
    }
    Ok(())
}
/// Returns true when a write-classified SQL statement produces tabular output rows (such as
/// `EXPLAIN ANALYZE <DML>` or `OPTIMIZE TABLE`) that protocol adapters like PGWire should stream
/// as a `RowDescription` + `DataRow` result set rather than discarding.
pub fn sql_write_returns_rows(sql: &str) -> bool {
    let Ok(stmt) = crate::syntax::parse(sql) else {
        return false;
    };
    matches!(stmt, Statement::Explain { .. })
        || matches!(
            stmt,
            Statement::Catalog(c) if matches!(c.as_ref(), goose_parser::CatalogCommand::Optimize { .. })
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
