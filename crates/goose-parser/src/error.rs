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

use crate::diagnostic;

/// Half-open byte offsets in the original statement or script.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SourceSpan {
    pub start: usize,
    pub end: usize,
}

impl SourceSpan {
    pub fn offset(self, base: usize) -> Self {
        Self {
            start: base + self.start,
            end: base + self.end,
        }
    }

    /// Resolve on the error path only. Columns count Unicode scalar values.
    pub fn line_column(self, source: &str) -> Option<(usize, usize)> {
        source.get(self.start..self.end)?;
        let prefix = &source[..self.start];
        Some((
            prefix.bytes().filter(|&b| b == b'\n').count() + 1,
            prefix.rsplit('\n').next()?.chars().count() + 1,
        ))
    }
}

/// Structured SQL lexical and syntax error carrying a byte span and source coordinates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    pub message: String,
    /// Half-open byte range in the submitted UTF-8 SQL.
    pub span: Option<SourceSpan>,
    pub related_span: Option<SourceSpan>,
    display_location: String,
}

impl ParseError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            span: None,
            related_span: None,
            display_location: String::new(),
        }
    }

    pub fn invalid_sql(message: impl Into<String>) -> Self {
        Self::new(message)
    }

    pub fn at(mut self, sql: &str, span: SourceSpan) -> Self {
        if self.span.is_none() && sql.get(span.start..span.end).is_some() {
            self.span = Some(span);
            self.locate(sql);
        }
        self
    }

    pub fn with_related_span(mut self, sql: &str, span: SourceSpan) -> Self {
        if sql.get(span.start..span.end).is_some() {
            self.related_span = Some(span);
            self.locate(sql);
        }
        self
    }

    /// Translate byte spans from a statement slice into a larger submitted script.
    pub fn remap(mut self, sql: &str, map: impl Fn(SourceSpan) -> SourceSpan) -> Self {
        self.span = self.span.map(&map);
        self.related_span = self.related_span.map(map);
        self.locate(sql);
        self
    }

    /// Append a `"did you mean '<candidate>'?"` suggestion when a close candidate exists.
    pub fn with_did_you_mean<'a>(
        mut self,
        input: &str,
        candidates: impl IntoIterator<Item = &'a str>,
    ) -> Self {
        if let Some(hint) = diagnostic::did_you_mean(input, candidates) {
            self.message.push_str(&format!("; {hint}"));
        }
        self
    }

    pub fn line_column(&self, sql: &str) -> Option<(usize, usize)> {
        self.span.and_then(|s| s.line_column(sql))
    }

    pub fn display_location(&self) -> &str {
        &self.display_location
    }

    /// Render the `^`-underlined source snippet for this error's span.
    pub fn snippet(&self, sql: &str) -> Option<String> {
        let span = self.span?;
        diagnostic::render_span_snippet(sql, span, self.related_span)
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
}

impl fmt::Display for ParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)?;
        f.write_str(&self.display_location)?;
        Ok(())
    }
}

impl std::error::Error for ParseError {}
