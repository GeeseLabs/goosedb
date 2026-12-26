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

//! Catalog, exploratory (`SUMMARIZE`/`PIVOT`/`UNPIVOT`), and sample procedure AST nodes.

use std::fmt;

use super::ddl::OptionValue;
use super::ddl::SqlOption;
use super::expr::Expr;
use super::expr::ExprWithAlias;
use super::expr::Ident;
use super::query::Query;
use super::query::QueryModifiers;
use crate::SourceSpan;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OptimizeKind {
    Auto,
    Table,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ContextTarget<Name = String> {
    Name(Vec<Name>),
    Location(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxSetting {
    ReadOnly,
    DenyLocal,
    MaxScanBytes,
    MaxMemory,
    TimeoutMs,
    MaxRecursionDepth,
    Lock,
}

impl SandboxSetting {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "sandbox_read_only",
            Self::DenyLocal => "sandbox_deny_local",
            Self::MaxScanBytes => "sandbox_max_scan_bytes",
            Self::MaxMemory => "sandbox_max_memory",
            Self::TimeoutMs => "sandbox_timeout_ms",
            Self::MaxRecursionDepth => "sandbox_max_recursion_depth",
            Self::Lock => "sandbox_lock",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxUpdate {
    ReadOnly(bool),
    DenyLocal(bool),
    MaxScanBytes(u64),
    MaxMemory(u64),
    TimeoutMs(u64),
    MaxRecursionDepth(u64),
    Lock(bool),
    Reset(SandboxSetting),
}

#[derive(Clone)]
pub enum CatalogStatement<Options, Name = String, Depth = u64, Sandbox = SandboxUpdate> {
    Use {
        database: Name,
        namespace: Option<Name>,
    },
    SetRecursionDepth(Option<Depth>),
    ShowRecursionDepth,
    SetSandbox(Sandbox),
    ShowSandbox,
    ShowDatabases,
    ShowSchemas {
        database: Option<Name>,
    },
    ShowTablesFrom {
        database: Name,
        namespace: Option<Name>,
    },
    ShowViewsFrom {
        database: Name,
        namespace: Option<Name>,
    },
    RegisterTable {
        name: Vec<Name>,
        location: String,
    },
    Optimize {
        kind: OptimizeKind,
        target: Option<ContextTarget<Name>>,
        options: Options,
    },
}

pub type CatalogCommand =
    CatalogStatement<Vec<SqlOption>, Ident, String, (SandboxSetting, Option<String>)>;

impl<T, N, D, S> CatalogStatement<T, N, D, S> {
    pub fn allowed_read_only(&self) -> bool {
        matches!(
            self,
            Self::Use { .. }
                | Self::SetRecursionDepth(_)
                | Self::ShowRecursionDepth
                | Self::SetSandbox(_)
                | Self::ShowSandbox
                | Self::ShowDatabases
                | Self::ShowSchemas { .. }
                | Self::ShowTablesFrom { .. }
                | Self::ShowViewsFrom { .. }
        )
    }
}

impl<T, N, D, S> fmt::Debug for CatalogStatement<T, N, D, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CatalogStatement([redacted])")
    }
}

#[derive(Debug)]
pub enum Exploratory {
    Summary(Box<Query>),
    Pivot {
        input: Box<Query>,
        on: Box<Expr>,
        values: Option<Vec<ExprWithAlias>>,
        aggregate: Box<Expr>,
        groups: Option<Vec<Expr>>,
    },
    Unpivot {
        input: Box<Query>,
        columns: Vec<ExprWithAlias>,
        name: Ident,
        value: Ident,
        include_nulls: bool,
    },
}

impl Exploratory {
    pub fn input(&self) -> &Query {
        match self {
            Self::Summary(query)
            | Self::Pivot { input: query, .. }
            | Self::Unpivot { input: query, .. } => query,
        }
    }
}

pub type ParsedExploratory = (Exploratory, Option<QueryModifiers>);

#[derive(Debug, Clone, Copy)]
pub enum SampleProcedure {
    LoadSample,
    SampleQuery,
}

impl SampleProcedure {
    pub fn writes_tables(self) -> bool {
        matches!(self, Self::LoadSample)
    }
}

#[derive(Debug)]
pub struct SampleArgument {
    pub name: Option<String>,
    pub value: OptionValue,
    pub span: SourceSpan,
}

#[derive(Debug)]
pub struct SampleCall {
    pub procedure: SampleProcedure,
    pub arguments: Vec<SampleArgument>,
    pub arguments_span: SourceSpan,
}
