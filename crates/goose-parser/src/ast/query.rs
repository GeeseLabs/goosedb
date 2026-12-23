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

use super::expr::*;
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
}
// A chain of set operators builds a left-deep tree; release it without recursion.
impl Drop for SetExpr {
    fn drop(&mut self) {
        let mut pending = Vec::new();
        let detach = |node: &mut SetExpr, pending: &mut Vec<SetExpr>| {
            if let SetExpr::SetOperation { left, right, .. } = node {
                for child in [left, right] {
                    pending.push(std::mem::replace(&mut **child, SetExpr::Values(Vec::new())));
                }
            }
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SetQuantifier {
    All,
    Distinct,
    None,
    AllByName,
    DistinctByName,
    ByName,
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
    pub span: Option<crate::SourceSpan>,
    /// Regular expression from `COLUMNS('pattern')`, which selects matching column names.
    pub columns_pattern: Option<String>,
    pub opt_ilike: Option<IlikeSelectItem>,
    pub opt_exclude: Option<ExcludeSelectItem>,
    pub opt_except: Option<ExceptSelectItem>,
    pub opt_replace: Option<ReplaceSelectItem>,
    pub opt_rename: Option<RenameSelectItem>,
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
pub struct IlikeSelectItem {
    pub pattern: String,
}
#[derive(Clone, Debug, PartialEq)]
pub enum ExcludeSelectItem {
    Single(ObjectName),
    Multiple(Vec<ObjectName>),
}
#[derive(Clone, Debug, PartialEq)]
pub struct ExceptSelectItem {
    pub first_element: Ident,
    pub additional_elements: Vec<Ident>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ReplaceSelectItem {
    pub items: Vec<ReplaceSelectElement>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ReplaceSelectElement {
    pub expr: Expr,
    pub column_name: Ident,
}
#[derive(Clone, Debug, PartialEq)]
pub enum RenameSelectItem {
    Single(IdentWithAlias),
    Multiple(Vec<IdentWithAlias>),
}
#[derive(Clone, Debug, PartialEq)]
pub struct IdentWithAlias {
    pub ident: Ident,
    pub alias: Ident,
}
#[derive(Clone, Debug, PartialEq)]
pub struct OrderBy {
    pub kind: OrderByKind,
}
#[derive(Clone, Debug, PartialEq)]
pub enum OrderByKind {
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
    pub columns: Vec<TableAliasColumnDef>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct TableAliasColumnDef {
    pub name: Ident,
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
#[derive(Clone, Debug, PartialEq)]
pub enum JoinConstraint {
    None,
    Natural,
    On(Expr),
    Using(Vec<ObjectName>),
}
#[derive(Clone, Debug, PartialEq)]
pub enum JoinOperator {
    Join(JoinConstraint),
    Inner(JoinConstraint),
    Left(JoinConstraint),
    LeftOuter(JoinConstraint),
    LeftSemi(JoinConstraint),
    LeftAnti(JoinConstraint),
    Right(JoinConstraint),
    RightOuter(JoinConstraint),
    FullOuter(JoinConstraint),
    CrossJoin(JoinConstraint),
    Semi(JoinConstraint),
    Anti(JoinConstraint),
    AsOf {
        match_condition: Expr,
        constraint: JoinConstraint,
    },
}
impl JoinOperator {
    pub fn validate_constraint(&self) -> Result<(), &'static str> {
        match self {
            Self::CrossJoin(JoinConstraint::None) | Self::AsOf { .. } => Ok(()),
            Self::CrossJoin(_) => Err("CROSS JOIN does not accept NATURAL, ON or USING"),
            Self::Join(c)
            | Self::Inner(c)
            | Self::Left(c)
            | Self::LeftOuter(c)
            | Self::Right(c)
            | Self::RightOuter(c)
            | Self::FullOuter(c)
            | Self::Semi(c)
            | Self::LeftSemi(c)
            | Self::Anti(c)
            | Self::LeftAnti(c) => {
                if matches!(c, JoinConstraint::None) {
                    return Err("JOIN requires ON or USING");
                }
                Ok(())
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum TableVersion {
    /// `[FOR] VERSION AS OF <expr>` — Iceberg snapshot ID.
    Version(Box<Expr>),
    /// `[FOR] TIMESTAMP AS OF <expr>` — Iceberg snapshot at or before a UTC timestamp.
    Timestamp(Box<Expr>),
}

impl TableVersion {
    pub fn expr(&self) -> &Expr {
        match self {
            Self::Version(expr) | Self::Timestamp(expr) => expr,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum TableFactor {
    Table {
        name: ObjectName,
        args: Option<TableFunctionArgs>,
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
        value_column: Vec<Expr>,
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
pub struct TableFunctionArgs {
    pub args: Vec<FunctionArg>,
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
