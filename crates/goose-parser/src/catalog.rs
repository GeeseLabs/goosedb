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

use super::ddl::SqlOption;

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

#[derive(Clone)]
pub enum CatalogStatement<Options, Name = String> {
    Use {
        database: Name,
        namespace: Option<Name>,
    },
    SetRecursionDepth(Option<String>),
    ShowRecursionDepth,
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

pub type CatalogCommand = CatalogStatement<Vec<SqlOption>, super::ast::Ident>;

impl<T, N> fmt::Debug for CatalogStatement<T, N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CatalogStatement([redacted])")
    }
}
