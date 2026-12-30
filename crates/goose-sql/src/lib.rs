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

//! SQL parser and binder lowering queries, CTEs, windows, `ROLLUP`/`CUBE`/`GROUPING SETS`,
//! `VARIANT` expressions, zero-catalog URI/table-function scans, `COPY TO/FROM`, `CTAS`, and
//! catalog DDL through `goose-function::type_check` into typed `goose-ir` plans.

mod binder;
mod error;
mod parameters;
mod syntax;

pub use binder::ContextOptions;
pub use binder::ContextStatement;
pub use binder::ContextTarget;
pub use binder::DynamicPivot;
pub use binder::IcebergMetadataTable;
pub use binder::OptimizeKind;
pub use binder::PreparedRemoteSql;
pub use binder::RemoteRewriteContext;
pub use binder::ResolvedTableSource;
pub use binder::SESSION_SETTINGS;
pub use binder::SampleCatalogKind;
pub use binder::SampleDestination;
pub use binder::SampleLoadSpec;
pub use binder::SandboxSetting;
pub use binder::SandboxUpdate;
pub use binder::ScanFileFormat;
pub use binder::SchemaProvider;
pub use binder::SessionSetting;
pub use binder::SettingDescriptor;
pub use binder::SinkResolution;
pub use binder::SinkTableTarget;
pub use binder::SqlBinder;
pub use binder::SqlStatement;
pub use binder::StatementSource;
pub use binder::StatementSources;
pub use binder::TABLE_FUNCTIONS;
pub use binder::TableFunctionSignature;
pub use binder::TableFunctionSpec;
pub use binder::TimeTravel;
pub use binder::context_statement_result_schema;
pub use binder::load_sample_result_schema;
pub use binder::lookup_setting;
pub use binder::mutates_temp_tables;
pub use binder::parse_context_sql;
pub use binder::prepare_remote_sql;
pub use binder::row_count_parameters;
pub use binder::sandbox_descriptor;
pub use binder::settings_schema;
pub use binder::sql_write_returns_rows;
pub use binder::statement_sources;
pub use binder::system_table_schema;
pub use binder::validate_read_only_sql;
pub use binder::validate_sql_syntax;
pub use error::SqlError;
pub use goose_function::COMPAT_SQL_SCALARS;
pub use goose_function::FuncRegistry;
pub use goose_ir::SourceSpan;
pub use goose_ir::display::ExplainFormat;
pub use goose_parser::CreateConflict;
pub use goose_parser::Kind;
pub use goose_parser::Token;
pub use goose_parser::edit_distance;
pub use goose_parser::lex;
pub use goose_parser::split_sql_prefix;
pub use goose_parser::split_sql_statement_ranges;
pub use goose_parser::split_sql_statements;
pub use goose_parser::strip_leading_sql_comments;
pub use parameters::BoundSql;
pub use parameters::bind_named_literals_mapped;
pub use parameters::bind_positional_literals;
pub use parameters::max_positional_parameter;
pub use syntax::ExplainOptions;

/// Renders a plain-text source snippet with line number gutter and `^` underline
/// for `span`, plus an optional secondary snippet for `related`.
pub fn render_span_snippet(
    source: &str,
    span: SourceSpan,
    related: Option<SourceSpan>,
) -> Option<String> {
    goose_parser::render_span_snippet(
        source,
        syntax::to_parser_span(span),
        related.map(syntax::to_parser_span),
    )
}

pub fn sql_to_plan(
    sql: &str,
    provider: &dyn SchemaProvider,
) -> exn::Result<SqlStatement, SqlError> {
    let mut binder = SqlBinder::new(provider);
    binder.sql_to_statement(sql)
}

/// Returns true when `sql` parses as a single query statement (not DDL, DML, or `EXPLAIN`).
pub fn is_plain_query_sql(sql: &str) -> bool {
    matches!(
        goose_parser::parse(sql),
        Ok(goose_parser::ast::Statement::Query(_))
    )
}

/// Finds `job('<ref>')` calls outside strings and comments, returning their byte
/// ranges and unquoted references. Scripts that do not tokenize are left to the parser.
pub fn job_function_calls(sql: &str) -> Vec<(std::ops::Range<usize>, String)> {
    use goose_parser::Kind;
    let Ok(tokens) = goose_parser::lex(sql) else {
        return Vec::new();
    };
    let tokens: Vec<_> = tokens
        .into_iter()
        .filter(|t| t.kind != Kind::Trivia)
        .collect();
    tokens
        .windows(4)
        .enumerate()
        .filter_map(|(idx, w)| {
            let [name, open, arg, close] = w else {
                return None;
            };
            if idx > 0 && tokens[idx - 1].text == "." {
                return None;
            }
            let call = name.kind == Kind::Word
                && name.text.eq_ignore_ascii_case("job")
                && open.text == "("
                && arg.kind == Kind::String
                && close.text == ")";
            let inner = arg.text.strip_prefix('\'')?.strip_suffix('\'')?;
            call.then(|| (name.span.start..close.span.end, inner.replace("''", "'")))
        })
        .collect()
}
