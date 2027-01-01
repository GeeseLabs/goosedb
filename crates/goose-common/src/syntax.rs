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

//! Leaf SQL syntax types shared across `goose-parser`, `goose-ir`, `goose-sql`,
//! and downstream crates without duplicating definitions or conversion shims.

use std::fmt;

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

/// Output representation for `EXPLAIN` statements.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ExplainFormat {
    #[default]
    Text,
    Json,
}

/// Options accepted by `EXPLAIN [ANALYZE] [VERBOSE] [FORMAT TEXT | JSON]`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExplainOptions {
    pub analyze: bool,
    pub verbose: bool,
    pub format: ExplainFormat,
}

/// Iceberg partition field transform shared by DDL parsing, IR plans, and writers.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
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

    /// The partition field name used when a statement gives none.
    pub fn default_field_name(self, column: &str) -> String {
        match self {
            Self::Identity => column.to_owned(),
            Self::Bucket(n) => format!("{column}_bucket_{n}"),
            Self::Truncate(n) => format!("{column}_trunc_{n}"),
            _ => format!("{column}_{self}"),
        }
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

/// Borrowed SQL identifier with its quoting flag.
/// Quoted identifiers match exact case; unquoted identifiers match ASCII case-insensitively.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdentRef<'a> {
    pub value: &'a str,
    pub quoted: bool,
}

impl<'a> IdentRef<'a> {
    #[inline]
    pub const fn new(value: &'a str, quoted: bool) -> Self {
        Self { value, quoted }
    }

    #[inline]
    pub fn matches(self, stored: &str) -> bool {
        if self.quoted {
            self.value == stored
        } else {
            self.value.eq_ignore_ascii_case(stored)
        }
    }
}

/// Owned SQL column name as written. An unquoted name is folded to lowercase and matches columns
/// regardless of ASCII case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnName {
    pub name: String,
    pub quoted: bool,
}

impl ColumnName {
    #[inline]
    pub fn as_ident_ref(&self) -> IdentRef<'_> {
        IdentRef::new(&self.name, self.quoted)
    }

    #[inline]
    pub fn matches(&self, column: &str) -> bool {
        self.as_ident_ref().matches(column)
    }
}
