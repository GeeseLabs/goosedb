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

mod command;
mod ddl;
mod expr;
mod query;

pub use command::CatalogCommand;
pub use command::CatalogStatement;
pub use command::ContextTarget;
pub use command::Exploratory;
pub use command::OptimizeKind;
pub use command::ParsedExploratory;
pub use command::SampleArgument;
pub use command::SampleCall;
pub use command::SampleProcedure;
pub use command::SandboxSetting;
pub use command::SandboxUpdate;
pub use ddl::AlterAction;
pub use ddl::ColumnAction;
pub use ddl::ColumnOverride;
pub use ddl::ColumnSetting;
pub use ddl::CopySource;
pub use ddl::CreateConflict;
pub use ddl::CreateSource;
pub use ddl::OptionAtom;
pub use ddl::OptionValue;
pub use ddl::ParsedAlterTable;
pub use ddl::ParsedCopy;
pub use ddl::ParsedCopyFrom;
pub use ddl::ParsedCreate;
pub use ddl::ParsedCreateView;
pub use ddl::PartitionExpr;
pub use ddl::PartitionTransform;
pub use ddl::SqlOption;
pub use ddl::StringSource;
pub use expr::BinaryOperator;
pub use expr::CaseWhen;
pub use expr::CastKind;
pub use expr::ColumnDef;
pub use expr::DataType;
pub use expr::DateTimeField;
pub use expr::DuplicateTreatment;
pub use expr::Expr;
pub use expr::ExprKind;
pub use expr::ExprWithAlias;
pub use expr::Function;
pub use expr::FunctionArg;
pub use expr::FunctionArgExpr;
pub use expr::FunctionArgOperator;
pub use expr::FunctionArgumentClause;
pub use expr::FunctionArgumentList;
pub use expr::FunctionArguments;
pub use expr::Ident;
pub use expr::InTarget;
pub use expr::Interval;
pub use expr::NullTreatment;
pub use expr::ObjectName;
pub use expr::Subscript;
pub use expr::TrimWhereField;
pub use expr::TypedString;
pub use expr::UnaryOperator;
pub use expr::Value;
pub use expr::ValueWithSpan;
pub use expr::WindowFrame;
pub use expr::WindowFrameBound;
pub use expr::WindowFrameUnits;
pub use expr::WindowSpec;
pub use expr::WindowType;
pub use query::Cte;
pub use query::Distinct;
pub use query::FetchClause;
pub use query::GroupByExpr;
pub use query::GroupByItem;
pub use query::IdentWithAlias;
pub use query::Join;
pub use query::JoinConstraint;
pub use query::JoinKind;
pub use query::JoinOperator;
pub use query::LimitClause;
pub use query::NamedWindowDefinition;
pub use query::NullInclusion;
pub use query::OrderBy;
pub use query::OrderByExpr;
pub use query::OrderByOptions;
pub use query::OrderBySort;
pub use query::PivotValueSource;
pub use query::Query;
pub use query::QueryModifiers;
pub use query::ReplaceSelectElement;
pub use query::ScopeClause;
pub use query::ScopeGroupBy;
pub use query::Select;
pub use query::SelectItem;
pub use query::SetExpr;
pub use query::SetOperator;
pub use query::SetQuantifier;
pub use query::TableAlias;
pub use query::TableFactor;
pub use query::TableSample;
pub use query::TableSampleMethod;
pub use query::TableSampleQuantity;
pub use query::TableSampleUnit;
pub use query::TableVersion;
pub use query::TableWithJoins;
pub use query::WildcardAdditionalOptions;
pub use query::With;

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
pub struct UpdateAssignment {
    pub column: ObjectName,
    pub value: Expr,
}

#[derive(Debug)]
pub enum MergeAction {
    Update(Vec<UpdateAssignment>),
    Delete,
    Insert {
        columns: Vec<ObjectName>,
        values: Vec<Expr>,
    },
}

#[derive(Debug)]
pub struct MergeClause {
    pub matched: bool,
    pub condition: Option<Expr>,
    pub action: MergeAction,
}

#[derive(Debug)]
pub enum Statement {
    Query(Box<Query>),
    Sample(SampleCall),
    Catalog(Box<CatalogCommand>),
    DescribeLocation((String, crate::SourceSpan)),
    Exploratory(Box<ParsedExploratory>),
    Copy(Box<ParsedCopy>),
    CopyFrom(Box<ParsedCopyFrom>),
    Create(Box<ParsedCreate>),
    Explain {
        keyword: crate::SourceSpan,
        statement: Box<Statement>,
        options: ExplainOptions,
    },
    Insert {
        options: Vec<SqlOption>,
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
    Update {
        table: ObjectName,
        alias: Option<Ident>,
        assignments: Vec<UpdateAssignment>,
        from: Vec<TableWithJoins>,
        selection: Option<Expr>,
    },
    Merge {
        table: ObjectName,
        alias: Option<Ident>,
        source: Box<TableWithJoins>,
        on: Expr,
        clauses: Vec<MergeClause>,
    },
    Drop {
        names: Vec<ObjectName>,
        temporary: bool,
        if_exists: bool,
        purge: bool,
    },
    ShowViews,
    CreateView(Box<ParsedCreateView>),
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
    AlterTable(Box<ParsedAlterTable>),
    ShowTables,
    Describe(ObjectName),
    Unsupported(&'static str),
}
