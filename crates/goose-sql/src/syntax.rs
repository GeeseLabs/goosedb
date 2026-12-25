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

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExplainOptions {
    pub analyze: bool,
    pub verbose: bool,
    pub format: goose_ir::display::ExplainFormat,
}

impl From<goose_parser::ExplainOptions> for ExplainOptions {
    fn from(options: goose_parser::ExplainOptions) -> Self {
        Self {
            analyze: options.analyze,
            verbose: options.verbose,
            format: match options.format {
                goose_parser::ExplainFormat::Text => goose_ir::display::ExplainFormat::Text,
                goose_parser::ExplainFormat::Json => goose_ir::display::ExplainFormat::Json,
            },
        }
    }
}

#[inline]
pub(crate) fn from_parser_span(span: goose_parser::SourceSpan) -> goose_ir::SourceSpan {
    goose_ir::SourceSpan {
        start: span.start,
        end: span.end,
    }
}

#[inline]
pub(crate) fn to_parser_span(span: goose_ir::SourceSpan) -> goose_parser::SourceSpan {
    goose_parser::SourceSpan {
        start: span.start,
        end: span.end,
    }
}

#[inline]
pub(crate) fn from_parser_partition_transform(
    transform: ast::PartitionTransform,
) -> goose_ir::PartitionTransform {
    match transform {
        ast::PartitionTransform::Identity => goose_ir::PartitionTransform::Identity,
        ast::PartitionTransform::Year => goose_ir::PartitionTransform::Year,
        ast::PartitionTransform::Month => goose_ir::PartitionTransform::Month,
        ast::PartitionTransform::Day => goose_ir::PartitionTransform::Day,
        ast::PartitionTransform::Hour => goose_ir::PartitionTransform::Hour,
        ast::PartitionTransform::Bucket(n) => goose_ir::PartitionTransform::Bucket(n),
        ast::PartitionTransform::Truncate(n) => goose_ir::PartitionTransform::Truncate(n),
    }
}

pub(crate) fn quoted_location(name: &str) -> exn::Result<String, SqlError> {
    goose_parser::quoted_location(name).map_err(SqlError::from_parse)
}

pub(crate) fn parse(sql: &str) -> exn::Result<ast::Statement, SqlError> {
    goose_parser::parse(sql).map_err(SqlError::from_parse)
}

pub(crate) fn catalog_command(sql: &str) -> exn::Result<Option<ast::CatalogCommand>, SqlError> {
    goose_parser::catalog_command(sql).map_err(SqlError::from_parse)
}
