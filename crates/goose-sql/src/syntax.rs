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

pub(crate) use goose_parser::ast;

use crate::SqlError;

pub(crate) fn quoted_location(name: &str) -> exn::Result<String, SqlError> {
    goose_parser::quoted_location(name).map_err(SqlError::from_parse)
}

pub(crate) fn parse(sql: &str) -> exn::Result<ast::Statement, SqlError> {
    goose_parser::parse(sql).map_err(SqlError::from_parse)
}

pub(crate) fn parse_spanned(
    sql: &str,
) -> exn::Result<(ast::Statement, goose_parser::SourceSpan), SqlError> {
    goose_parser::parse_spanned(sql).map_err(SqlError::from_parse)
}

pub(crate) fn catalog_command(sql: &str) -> exn::Result<Option<ast::CatalogCommand>, SqlError> {
    goose_parser::catalog_command(sql).map_err(SqlError::from_parse)
}
