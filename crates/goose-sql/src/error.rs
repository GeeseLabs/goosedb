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

use std::fmt;

use exn::Exn;
use goose_function::FunctionError;
use goose_ir::ErrorCode;
use goose_ir::IrError;
use goose_parser::ParseError;

/// Structured SQL parsing and binding error carrying a typed `ErrorCode`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlError {
    pub code: ErrorCode,
    pub message: String,
    pub diagnostic: Option<goose_ir::TypeDiagnostic>,
    /// Types of the primary and related expressions in a conflict.
    pub conflicting_types: Option<Box<[goose_ir::DataType; 2]>>,
    /// Half-open byte range in the submitted UTF-8 SQL.
    pub span: Option<crate::SourceSpan>,
    pub related_span: Option<crate::SourceSpan>,
    pub(crate) column_not_found: bool,
    display_location: String,
}

pub(crate) trait IntoIrSpan {
    fn into_ir_span(self) -> Option<crate::SourceSpan>;
}

impl IntoIrSpan for crate::SourceSpan {
    fn into_ir_span(self) -> Option<crate::SourceSpan> {
        Some(self)
    }
}

impl IntoIrSpan for Option<crate::SourceSpan> {
    fn into_ir_span(self) -> Option<crate::SourceSpan> {
        self
    }
}

impl IntoIrSpan for goose_parser::SourceSpan {
    fn into_ir_span(self) -> Option<crate::SourceSpan> {
        Some(crate::syntax::from_parser_span(self))
    }
}

impl IntoIrSpan for Option<goose_parser::SourceSpan> {
    fn into_ir_span(self) -> Option<crate::SourceSpan> {
        self.map(crate::syntax::from_parser_span)
    }
}

impl SqlError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            diagnostic: None,
            conflicting_types: None,
            span: None,
            related_span: None,
            column_not_found: false,
            display_location: String::new(),
        }
    }

    pub(crate) fn with_span(mut self, span: impl IntoIrSpan) -> Self {
        self.span = self.span.or(span.into_ir_span());
        self
    }

    pub fn at(mut self, sql: &str, span: crate::SourceSpan) -> Self {
        if self.span.is_none() && sql.get(span.start..span.end).is_some() {
            self.span = Some(span);
            self.locate(sql);
        }
        self
    }

    /// Translate a diagnostic from a statement or rewritten input into the submitted SQL.
    pub fn remap(
        mut self,
        sql: &str,
        map: impl Fn(crate::SourceSpan) -> crate::SourceSpan,
    ) -> Self {
        self.span = self.span.map(&map);
        self.related_span = self.related_span.map(map);
        self.locate(sql);
        self
    }

    pub(crate) fn locate(&mut self, sql: &str) {
        self.display_location.clear();
        if let Some((line, column)) = self.span.and_then(|s| s.line_column(sql)) {
            self.display_location = format!(" at line {line}, column {column}");
            if let Some((line, column)) = self.related_span.and_then(|s| s.line_column(sql)) {
                self.display_location.push_str(&format!(
                    " (related expression at line {line}, column {column})"
                ));
            }
        }
    }

    pub fn invalid_sql(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::InvalidSql, message)
    }

    pub(crate) fn column_not_found(message: impl Into<String>) -> Self {
        let mut error = Self::invalid_sql(message);
        error.column_not_found = true;
        error
    }

    pub fn table_not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TableNotFound, message)
    }

    pub fn ambiguous_column(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::AmbiguousColumn, message)
    }

    pub(crate) fn signature(message: impl Into<String>) -> Self {
        let mut error = Self::invalid_sql(message);
        error.diagnostic = Some(goose_ir::TypeDiagnostic::NoMatchingSignature);
        error
    }

    pub fn type_mismatch(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::TypeMismatch, message)
    }

    pub fn overflow(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Overflow, message)
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    pub(crate) fn at_span(err: Exn<Self>, span: impl IntoIrSpan) -> Exn<Self> {
        if err.span.is_some() {
            return err;
        }
        let Some(span) = span.into_ir_span() else {
            return err;
        };
        let mut located = (*err).clone();
        located.span = Some(span);
        err.raise(located)
    }

    /// Append a `"did you mean '<candidate>'?"` suggestion when a close candidate exists.
    pub fn with_did_you_mean<'a>(
        mut self,
        input: &str,
        candidates: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        if let Some(hint) = goose_parser::did_you_mean(input, candidates) {
            self.message.push_str(&format!("; {hint}"));
        }
        self
    }

    pub fn line_column(&self, sql: &str) -> Option<(usize, usize)> {
        self.span.and_then(|s| s.line_column(sql))
    }

    /// Render the `^`-underlined source snippet for this error's span.
    pub fn snippet(&self, sql: &str) -> Option<String> {
        let span = self.span?;
        crate::render_span_snippet(sql, span, self.related_span)
    }

    /// Format the error headline (including line/column) together with its source snippet.
    pub fn format_with_source(&self, sql: &str) -> String {
        let mut copy = self.clone();
        copy.locate(sql);
        match copy.snippet(sql) {
            Some(snippet) => format!("{copy}\n{snippet}"),
            None => copy.to_string(),
        }
    }

    pub fn from_parse(err: Exn<ParseError>) -> Exn<Self> {
        let mut result = Self::invalid_sql(err.message.clone());
        result.span = err.span.map(crate::syntax::from_parser_span);
        result.related_span = err.related_span.map(crate::syntax::from_parser_span);
        result.display_location = err.display_location().to_string();
        err.raise(result)
    }

    pub fn from_function(err: Exn<FunctionError>) -> Exn<Self> {
        let code = err.code;
        let message = err.message.clone();
        let mut result = Self::new(code, message);
        result.diagnostic = err.diagnostic;
        result.conflicting_types = err.conflicting_types.clone();
        result.span = err.span;
        result.related_span = err.related_span;
        err.raise(result)
    }
}

impl From<IrError> for SqlError {
    fn from(err: IrError) -> Self {
        Self::new(err.code(), err.to_string())
    }
}

impl fmt::Display for SqlError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(diagnostic) = self.diagnostic {
            write!(f, "[{}] ", diagnostic.id())?;
        }
        f.write_str(&self.message)?;
        f.write_str(&self.display_location)?;
        Ok(())
    }
}

impl std::error::Error for SqlError {}
