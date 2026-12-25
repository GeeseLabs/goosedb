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

mod expr;
mod query;
pub use expr::*;
pub use query::*;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ExplainFormat {
    #[default]
    Text,
    Json,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ExplainOptions {
    pub analyze: bool,
    pub verbose: bool,
    pub format: ExplainFormat,
}

#[derive(Debug)]
pub enum Statement {
    Query(Box<Query>),
    Sample(super::sample::SampleCall),
    Catalog(Box<super::catalog::CatalogCommand>),
    DescribeLocation((String, crate::SourceSpan)),
    Exploratory(Box<super::exploratory::ParsedExploratory>),
    Copy(Box<super::ddl::ParsedCopy>),
    CopyFrom(Box<super::ddl::ParsedCopyFrom>),
    Create(Box<super::ddl::ParsedCreate>),
    Explain {
        keyword: crate::SourceSpan,
        statement: Box<Statement>,
        options: ExplainOptions,
    },
    Insert {
        options: Vec<super::ddl::SqlOption>,
        table: ObjectName,
        columns: Vec<ObjectName>,
        by_name: bool,
        source: Box<Query>,
        overwrite: bool,
    },
    Delete {
        table: ObjectName,
        alias: Option<Ident>,
        selection: Option<Expr>,
    },
    Drop {
        names: Vec<ObjectName>,
        temporary: bool,
        if_exists: bool,
        purge: bool,
    },
    ShowViews,
    CreateView(Box<super::ddl::ParsedCreateView>),
    DropView {
        name: ObjectName,
        if_exists: bool,
        temporary: bool,
    },
    CreateSchema {
        name: ObjectName,
        if_not_exists: bool,
    },
    DropSchema {
        name: ObjectName,
        if_exists: bool,
        cascade: bool,
    },
    AlterTable(Box<super::ddl::ParsedAlterTable>),
    ShowTables,
    Describe(ObjectName),
    Unsupported(&'static str),
}
