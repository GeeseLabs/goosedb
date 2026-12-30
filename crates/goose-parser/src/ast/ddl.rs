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

//! DDL, COPY, ALTER TABLE, and storage option AST nodes.

use std::fmt;

use crate::SourceSpan;
use crate::ast::expr::ColumnDef;
use crate::ast::expr::DataType;
use crate::ast::expr::Ident;
use crate::ast::expr::ObjectName;
use crate::ast::query::OrderByExpr;
use crate::ast::query::Query;
use crate::ast::query::TableVersion;
use crate::lexer::Kind;
use crate::lexer::Token;

/// Conflict policy for `CREATE [OR REPLACE] ... [IF NOT EXISTS]` statements.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CreateConflict {
    #[default]
    Error,
    Replace,
    Ignore,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PartitionTransform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
}

impl PartitionTransform {
    pub fn parse(name: &str) -> Option<Self> {
        let name = name.to_ascii_lowercase();
        Some(match name.as_str() {
            "identity" => Self::Identity,
            "year" => Self::Year,
            "month" => Self::Month,
            "day" => Self::Day,
            "hour" => Self::Hour,
            _ => {
                let (kind, argument) = name.strip_suffix(']')?.split_once('[')?;
                let width: u32 = argument.parse().ok()?;
                if width == 0 || width > i32::MAX as u32 {
                    return None;
                }
                match kind {
                    "bucket" => Self::Bucket(width),
                    "truncate" => Self::Truncate(width),
                    _ => return None,
                }
            }
        })
    }
}

impl fmt::Display for PartitionTransform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity => f.write_str("identity"),
            Self::Year => f.write_str("year"),
            Self::Month => f.write_str("month"),
            Self::Day => f.write_str("day"),
            Self::Hour => f.write_str("hour"),
            Self::Bucket(n) => write!(f, "bucket[{n}]"),
            Self::Truncate(n) => write!(f, "truncate[{n}]"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SqlOption {
    pub key: String,
    pub member: Option<Ident>,
    pub value: OptionValue,
    pub span: SourceSpan,
}

impl SqlOption {
    pub fn key_text(&self) -> std::borrow::Cow<'_, str> {
        match &self.member {
            Some(id) => format!("{}.{}", self.key, id.value).into(),
            None => self.key.as_str().into(),
        }
    }
}

#[derive(Debug, Clone)]
pub enum OptionValue {
    Flag,
    Scalar(OptionAtom),
    List(Vec<OptionAtom>),
}

#[derive(Debug, Clone)]
pub enum OptionAtom {
    Identifier(Ident),
    String(String, StringSource),
    Number(String),
}

/// Byte positions in a decoded option can diverge from the submitted SQL at
/// doubled quotes and escape sequences. Store only the changes in that offset.
#[derive(Debug, Clone)]
pub struct StringSource {
    pub span: SourceSpan,
    shifts: Vec<(usize, usize)>,
}

impl StringSource {
    pub fn offset(&self, decoded: usize) -> usize {
        let n = self.shifts.partition_point(|&(pos, _)| pos <= decoded);
        self.span.start + decoded + self.shifts[..n].last().map_or(0, |&(_, shift)| shift)
    }
}

impl OptionAtom {
    pub(crate) fn string(token: Token<'_>) -> Self {
        let prefix = if token.kind == Kind::String { 1 } else { 2 };
        let span = SourceSpan {
            start: token.span.start + prefix,
            end: token.span.end - 1,
        };
        let mut shifts = Vec::new();
        let value = if token.kind == Kind::EscapedString {
            let mut text = String::new();
            let mut shift = 0;
            let mut record = |pos: usize, raw: usize| {
                if raw - pos != shift {
                    shift = raw - pos;
                    shifts.push((pos, shift));
                }
            };
            crate::lexer::escape_literal(token.text, |raw, ch| {
                record(text.len(), raw);
                text.push(ch);
            })
            .expect("validated escape literal");
            record(text.len(), span.end - span.start);
            text
        } else {
            let text = token.value();
            shifts.extend(
                text.match_indices('\'')
                    .enumerate()
                    .map(|(i, (pos, _))| (pos + 1, i + 1)),
            );
            text
        };
        Self::String(value, StringSource { span, shifts })
    }

    pub fn into_text(self) -> String {
        match self {
            Self::Identifier(id) => id.value,
            Self::String(value, _) | Self::Number(value) => value,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub enum ColumnSetting {
    Encoding,
    Compression,
}

#[derive(Debug)]
pub struct ColumnOverride {
    pub column: Ident,
    pub setting: ColumnSetting,
    pub value: String,
    pub span: SourceSpan,
}

#[derive(Debug)]
pub enum CopySource {
    Query(Box<Query>),
    Table(ObjectName),
}

#[derive(Debug)]
pub struct ParsedCopy {
    pub source: CopySource,
    pub target_path: (String, SourceSpan),
    pub options: Vec<SqlOption>,
}

#[derive(Debug)]
pub struct ParsedCopyFrom {
    pub name: ObjectName,
    pub location: (String, SourceSpan),
    pub options: Vec<SqlOption>,
}

#[derive(Debug)]
pub enum CreateSource {
    Columns(Vec<ColumnDef>),
    Query(Box<Query>, Option<Vec<ColumnDef>>),
    Clone {
        source: ObjectName,
        version: Option<TableVersion>,
    },
}

#[derive(Debug)]
pub struct PartitionExpr {
    pub column: Ident,
    pub transform: PartitionTransform,
    pub span: Option<SourceSpan>,
}

impl From<Ident> for PartitionExpr {
    fn from(column: Ident) -> Self {
        Self {
            span: column.span,
            column,
            transform: PartitionTransform::Identity,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ParsedCreateView {
    pub options: Vec<SqlOption>,
    pub name: ObjectName,
    pub columns: Option<Vec<Ident>>,
    pub query: Box<Query>,
    pub query_sql_span: SourceSpan,
    pub conflict: CreateConflict,
    pub temporary: bool,
}

#[derive(Debug)]
pub struct ParsedCreate {
    pub order_by: Vec<OrderByExpr>,
    pub temporary: bool,
    pub table_name: ObjectName,
    pub source: CreateSource,
    pub partition_fields: Vec<PartitionExpr>,
    pub partition_span: Option<SourceSpan>,
    pub partition_columns: Vec<ColumnDef>,
    pub storage_span: Option<SourceSpan>,
    pub options: Vec<SqlOption>,
    pub column_overrides: Vec<ColumnOverride>,
    pub conflict: CreateConflict,
}

/// One `ALTER TABLE` statement. Each statement carries a single change.
#[derive(Debug)]
pub struct ParsedAlterTable {
    pub table: ObjectName,
    pub action: AlterAction,
}

#[derive(Debug)]
pub enum AlterAction {
    AddColumn {
        column: ColumnDef,
        comment: Option<String>,
        if_not_exists: bool,
    },
    DropColumn {
        name: Ident,
        if_exists: bool,
    },
    RenameColumn {
        name: Ident,
        new_name: Ident,
    },
    AlterColumn {
        name: Ident,
        change: ColumnAction,
    },
    SetProperties(Vec<SqlOption>),
    UnsetProperties {
        keys: Vec<(String, SourceSpan)>,
        if_exists: bool,
    },
    AddPartitionField {
        field: PartitionExpr,
        name: Option<Ident>,
    },
    DropPartitionField(Ident),
    RenameTable(ObjectName),
}

#[derive(Debug)]
pub enum ColumnAction {
    Type(DataType),
    DropNotNull,
    SetNotNull(SourceSpan),
    Comment(String),
}
