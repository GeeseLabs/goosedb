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

//! Catalog, `SHOW`, exploratory (`SUMMARIZE`/`PIVOT`/`UNPIVOT`), and sample procedure AST nodes.

use std::fmt;

use crate::SourceSpan;
use crate::ast::ddl::OptionValue;
use crate::ast::ddl::SqlOption;
use crate::ast::expr::Expr;
use crate::ast::expr::ExprWithAlias;
use crate::ast::expr::Ident;
use crate::ast::expr::ObjectName;
use crate::ast::query::Query;
use crate::ast::query::QueryModifiers;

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

/// A session or catalog command that is not a query.
#[derive(Clone)]
pub enum CatalogCommand {
    Use {
        database: Ident,
        namespace: Option<Ident>,
    },
    /// `SET [LOCAL | SESSION] <name> (= | TO) <value>`. `value` is `None` for `DEFAULT`
    /// and for `RESET <name>`. The binder validates the name and value against the session
    /// settings registry.
    Set { name: Ident, value: Option<String> },
    /// `REGISTER TABLE <name> [USING <format>] LOCATION '<uri>'`.
    RegisterTable {
        name: Vec<Ident>,
        format: Option<Ident>,
        location: String,
    },
    /// `OPTIMIZE [TABLE] [<target>] [WITH (...)]`.
    Optimize {
        kind: OptimizeKind,
        target: Option<ContextTarget<Ident>>,
        options: Vec<SqlOption>,
    },
}

impl CatalogCommand {
    pub fn allowed_read_only(&self) -> bool {
        matches!(self, Self::Use { .. } | Self::Set { .. })
    }
}

impl fmt::Debug for CatalogCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CatalogCommand([redacted])")
    }
}

/// `SHOW ...` sugar. Each form lowers to a query over the read-only `system` schema.
#[derive(Clone, Debug)]
pub enum ShowStatement {
    Catalogs,
    Schemas {
        catalog: Option<Ident>,
    },
    Tables {
        catalog: Option<Ident>,
        schema: Option<Ident>,
    },
    Views {
        catalog: Option<Ident>,
        schema: Option<Ident>,
    },
    Properties(ObjectName),
    Settings,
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
