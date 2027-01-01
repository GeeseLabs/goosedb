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

use crate::SourceSpan;
use crate::ast::expr::Expr;
use crate::ast::expr::ExprKind;
use crate::ast::expr::ExprWithAlias;
use crate::ast::expr::FunctionArg;
use crate::ast::expr::Ident;
use crate::ast::expr::ObjectName;
use crate::ast::expr::ValueWithSpan;
use crate::ast::expr::WindowType;

#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub with: Option<With>,
    pub body: Box<SetExpr>,
    pub modifiers: QueryModifiers,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueryModifiers {
    pub order_by: Option<OrderBy>,
    pub limit_clause: Option<LimitClause>,
    pub fetch: Option<FetchClause>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct FetchClause {
    pub quantity: Option<Expr>,
    pub percent: bool,
    pub with_ties: bool,
}
#[derive(Clone, Debug, PartialEq)]
pub struct With {
    pub recursive: bool,
    pub cte_tables: Vec<Cte>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Cte {
    /// An explicit MATERIALIZED definition retains a shared evaluation.
    pub materialized: Option<bool>,
    pub alias: TableAlias,
    pub query: Box<Query>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum SetExpr {
    Select(Box<Select>),
    Values(Vec<Vec<Expr>>),
    Query(Box<Query>),
    SetOperation {
        left: Box<SetExpr>,
        right: Box<SetExpr>,
        op: SetOperator,
        set_quantifier: SetQuantifier,
    },
    ScopePipeline {
        source: Box<SetExpr>,
        clauses: Vec<ScopeClause>,
    },
}
#[derive(Clone, Debug, PartialEq)]
pub struct GroupByItem {
    pub expr: Expr,
    pub alias: Option<Ident>,
}

impl GroupByItem {
    /// Returns true for `ROLLUP(...)`, `CUBE(...)`, `GROUPING SETS(...)`, or empty `()`.
    pub fn is_extended_grouping(&self) -> bool {
        matches!(
            &self.expr.kind,
            ExprKind::GroupingSets(_) | ExprKind::Rollup(_) | ExprKind::Cube(_)
        ) || matches!(&self.expr.kind, ExprKind::Tuple(v) if v.is_empty())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ScopeGroupBy {
    None,
    All,
    Items(Vec<GroupByItem>),
}

impl ScopeGroupBy {
    pub fn has_extended_grouping(&self) -> bool {
        matches!(self, Self::Items(items) if items.iter().any(GroupByItem::is_extended_grouping))
    }
}
#[derive(Clone, Debug, PartialEq)]
pub enum ScopeClause {
    Select {
        distinct: Option<Distinct>,
        projection: Vec<SelectItem>,
        span: SourceSpan,
    },
    Where {
        predicate: Expr,
        span: SourceSpan,
    },
    Join {
        join: Join,
        span: SourceSpan,
    },
    Aggregate {
        group_by: ScopeGroupBy,
        within_group: Vec<OrderByExpr>,
        aggregates: Vec<SelectItem>,
        span: SourceSpan,
    },
    Window {
        partition_by: Vec<Expr>,
        within_group: Vec<OrderByExpr>,
        windows: Vec<SelectItem>,
        span: SourceSpan,
    },
    Distinct {
        span: SourceSpan,
    },
    DistinctOn {
        keys: Vec<Expr>,
        by: Vec<OrderByExpr>,
        span: SourceSpan,
    },
    OrderBy {
        order_by: OrderBy,
        span: SourceSpan,
    },
    Limit {
        limit_clause: Option<LimitClause>,
        fetch: Option<FetchClause>,
        span: SourceSpan,
    },
    Sample {
        sample: TableSample,
        span: SourceSpan,
    },
    SetOp {
        op: SetOperator,
        quantifier: SetQuantifier,
        right: Box<Query>,
        span: SourceSpan,
    },
    Summarize {
        span: SourceSpan,
    },
}
// A chain of set operators or nested pipelines can build a deep tree; release without recursion.
impl Drop for SetExpr {
    fn drop(&mut self) {
        let mut pending = Vec::new();
        let detach = |node: &mut SetExpr, pending: &mut Vec<SetExpr>| match node {
            SetExpr::SetOperation { left, right, .. } => {
                for child in [left, right] {
                    pending.push(std::mem::replace(&mut **child, SetExpr::Values(Vec::new())));
                }
            }
            SetExpr::Query(query) => {
                pending.push(std::mem::replace(
                    &mut *query.body,
                    SetExpr::Values(Vec::new()),
                ));
            }
            SetExpr::ScopePipeline { source, clauses } => {
                pending.push(std::mem::replace(
                    &mut **source,
                    SetExpr::Values(Vec::new()),
                ));
                for clause in clauses.iter_mut() {
                    if let ScopeClause::SetOp { right, .. } = clause {
                        pending.push(std::mem::replace(
                            &mut *right.body,
                            SetExpr::Values(Vec::new()),
                        ));
                    }
                }
            }
            SetExpr::Select(_) | SetExpr::Values(_) => {}
        };
        detach(self, &mut pending);
        while let Some(mut node) = pending.pop() {
            detach(&mut node, &mut pending);
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetOperator {
    Union,
    Except,
    Intersect,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SetQuantifier {
    pub all: bool,
    pub by_name: bool,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Select {
    pub projection: Vec<SelectItem>,
    pub from: Vec<TableWithJoins>,
    pub selection: Option<Expr>,
    pub distinct: Option<Distinct>,
    pub group_by: GroupByExpr,
    pub having: Option<Expr>,
    pub qualify: Option<Expr>,
    pub named_window: Vec<NamedWindowDefinition>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Distinct {
    All,
    Rows,
    On(Vec<Expr>),
}
#[derive(Clone, Debug, PartialEq)]
pub enum GroupByExpr {
    All,
    Expressions(Vec<Expr>),
}
#[derive(Clone, Debug, PartialEq)]
pub struct NamedWindowDefinition(pub Ident, pub WindowType);
#[derive(Clone, Debug, PartialEq)]
pub enum SelectItem {
    UnnamedExpr(Expr),
    ExprWithAlias { expr: Expr, alias: Ident },
    Wildcard(WildcardAdditionalOptions),
    QualifiedWildcard(ObjectName, WildcardAdditionalOptions),
}
#[derive(Clone, Debug, Default)]
pub struct WildcardAdditionalOptions {
    pub span: Option<SourceSpan>,
    /// Regular expression from `COLUMNS('pattern')`, which selects matching column names.
    pub columns_pattern: Option<String>,
    pub opt_ilike: Option<String>,
    pub opt_exclude: Vec<ObjectName>,
    pub opt_except: Vec<Ident>,
    pub opt_replace: Vec<ReplaceSelectElement>,
    pub opt_rename: Vec<IdentWithAlias>,
}
impl PartialEq for WildcardAdditionalOptions {
    fn eq(&self, rhs: &Self) -> bool {
        self.columns_pattern == rhs.columns_pattern
            && self.opt_ilike == rhs.opt_ilike
            && self.opt_exclude == rhs.opt_exclude
            && self.opt_except == rhs.opt_except
            && self.opt_replace == rhs.opt_replace
            && self.opt_rename == rhs.opt_rename
    }
}
#[derive(Clone, Debug, PartialEq)]
pub struct ReplaceSelectElement {
    pub expr: Expr,
    pub column_name: Ident,
}
#[derive(Clone, Debug, PartialEq)]
pub struct IdentWithAlias {
    pub ident: Ident,
    pub alias: Ident,
}
#[derive(Clone, Debug, PartialEq)]
pub enum OrderBy {
    All(OrderByOptions),
    Expressions(Vec<OrderByExpr>),
}
#[derive(Clone, Debug, PartialEq)]
pub struct OrderByExpr {
    pub expr: Expr,
    pub options: OrderByOptions,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct OrderByOptions {
    pub sort: Option<OrderBySort>,
    pub nulls_first: Option<bool>,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum OrderBySort {
    Asc,
    Desc,
}
#[derive(Clone, Debug, PartialEq)]
pub struct LimitClause {
    pub limit: Option<Expr>,
    pub offset: Option<Expr>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TableAlias {
    pub name: Ident,
    pub columns: Vec<Ident>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TableWithJoins {
    pub relation: TableFactor,
    pub joins: Vec<Join>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Join {
    pub relation: TableFactor,
    pub join_operator: JoinOperator,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JoinKind {
    Inner,
    LeftOuter,
    RightOuter,
    FullOuter,
    LeftSemi,
    LeftAnti,
}
#[derive(Clone, Debug, PartialEq)]
pub enum JoinConstraint {
    Natural,
    On(Expr),
    Using(Vec<ObjectName>),
}
#[derive(Clone, Debug, PartialEq)]
pub enum JoinOperator {
    Cross,
    Regular {
        kind: JoinKind,
        constraint: JoinConstraint,
    },
    AsOf {
        left: bool,
        match_condition: Option<Expr>,
        on: Option<Expr>,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum TableVersion {
    /// `[FOR] VERSION AS OF <expr>` or `AT (VERSION => <expr>)` — Iceberg snapshot ID.
    Version(Box<Expr>),
    /// `[FOR] TIMESTAMP AS OF <expr>` or `AT (TIMESTAMP => <expr>)` — Iceberg snapshot at or before
    /// a UTC timestamp.
    Timestamp(Box<Expr>),
    /// `[FOR] BRANCH AS OF <expr>` or `AT (BRANCH => <expr>)` — named Iceberg branch ref.
    Branch(Box<Expr>),
    /// `[FOR] TAG AS OF <expr>` or `AT (TAG => <expr>)` — named Iceberg tag ref.
    Tag(Box<Expr>),
}

impl TableVersion {
    pub fn expr(&self) -> &Expr {
        match self {
            Self::Version(expr) | Self::Timestamp(expr) | Self::Branch(expr) | Self::Tag(expr) => {
                expr
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum TableFactor {
    Table {
        lateral: bool,
        name: ObjectName,
        args: Option<Vec<FunctionArg>>,
        with_ordinality: bool,
        version: Option<TableVersion>,
        alias: Option<TableAlias>,
        sample: Option<Box<TableSample>>,
    },
    Derived {
        lateral: bool,
        subquery: Box<Query>,
        alias: Option<TableAlias>,
        sample: Option<Box<TableSample>>,
    },
    NestedJoin {
        table_with_joins: Box<TableWithJoins>,
        alias: Option<TableAlias>,
    },
    Unnest {
        alias: Option<TableAlias>,
        array_exprs: Vec<Expr>,
        with_ordinality: bool,
    },
    Flatten {
        lateral: bool,
        args: Vec<Expr>,
        alias: Option<TableAlias>,
    },
    Pivot {
        table: Box<TableFactor>,
        aggregate_functions: Vec<ExprWithAlias>,
        value_column: Box<Expr>,
        value_source: PivotValueSource,
        alias: Option<TableAlias>,
    },
    Unpivot {
        table: Box<TableFactor>,
        value: Expr,
        name: Ident,
        columns: Vec<ExprWithAlias>,
        null_inclusion: Option<NullInclusion>,
        alias: Option<TableAlias>,
    },
}
#[derive(Clone, Debug, PartialEq)]
pub enum PivotValueSource {
    List(Vec<ExprWithAlias>),
    Any(Vec<OrderByExpr>),
    Subquery(Box<Query>),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NullInclusion {
    IncludeNulls,
    ExcludeNulls,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TableSample {
    pub name: Option<TableSampleMethod>,
    pub quantity: TableSampleQuantity,
    pub seed: Option<ValueWithSpan>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum TableSampleMethod {
    Bernoulli,
    System,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TableSampleQuantity {
    pub value: Expr,
    pub unit: Option<TableSampleUnit>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum TableSampleUnit {
    Rows,
    Percent,
}
