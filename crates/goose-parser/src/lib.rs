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

//! Standalone SQL lexer, AST, Pratt/statement parser, script splitter, and source diagnostics.

pub mod ast;
mod diagnostic;
mod error;
mod lexer;
mod parser;
mod split;

pub use ast::CatalogCommand;
pub use ast::CatalogStatement;
pub use ast::ContextTarget;
pub use ast::CreateConflict;
pub use ast::ExplainFormat;
pub use ast::ExplainOptions;
pub use ast::OptimizeKind;
pub use ast::SandboxSetting;
pub use ast::SandboxUpdate;
pub use diagnostic::did_you_mean;
pub use diagnostic::edit_distance;
pub use diagnostic::render_span_snippet;
pub use diagnostic::suggest_similar;
pub use error::ParseError;
pub use error::SourceSpan;
pub use lexer::Kind;
pub use lexer::Token;
pub use lexer::lex;
pub use lexer::quoted_location;
pub use parser::catalog_command;
pub use parser::parse;
pub use parser::parse_data_type;
pub use split::split_sql_prefix;
pub use split::split_sql_statement_ranges;
pub use split::split_sql_statements;
pub use split::strip_leading_sql_comments;
