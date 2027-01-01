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

use goose_common::IdentRef;

use crate::SourceSpan;
use crate::ast::query::OrderByExpr;
use crate::ast::query::Query;

#[derive(Clone, Debug)]
pub struct Ident {
    pub value: String,
    pub quote_style: Option<char>,
    pub span: Option<SourceSpan>,
}
impl Ident {
    pub fn new(value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            quote_style: None,
            span: None,
        }
    }
    pub fn with_quote(q: char, value: impl Into<String>) -> Self {
        Self {
            value: value.into(),
            quote_style: Some(q),
            span: None,
        }
    }
    pub fn as_ident_ref(&self) -> IdentRef<'_> {
        IdentRef::new(&self.value, self.quote_style.is_some())
    }
}

impl<'a> From<&'a Ident> for IdentRef<'a> {
    fn from(ident: &'a Ident) -> Self {
        ident.as_ident_ref()
    }
}
impl fmt::Display for Ident {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.quote_style {
            Some(q) => write!(
                f,
                "{q}{}{q}",
                self.value.replace(q, &q.to_string().repeat(2))
            ),
            None => f.write_str(&self.value),
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectName(pub Vec<Ident>);
impl From<Ident> for ObjectName {
    fn from(id: Ident) -> Self {
        Self(vec![id])
    }
}
impl From<Vec<Ident>> for ObjectName {
    fn from(ids: Vec<Ident>) -> Self {
        Self(ids)
    }
}
impl fmt::Display for ObjectName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (n, id) in self.0.iter().enumerate() {
            if n > 0 {
                f.write_str(".")?;
            }
            write!(f, "{id}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Number(String),
    String(String),
    HexStringLiteral(String),
    Boolean(bool),
    Null,
    Placeholder(String),
}
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(s) | Self::Placeholder(s) => f.write_str(s),
            Self::Null => f.write_str("NULL"),
            Self::Boolean(b) => f.write_str(if *b { "true" } else { "false" }),
            Self::String(s) => write!(f, "'{}'", s.replace('\'', "''")),
            Self::HexStringLiteral(s) => write!(f, "X'{s}'"),
        }
    }
}
#[derive(Clone, Debug)]
pub struct ValueWithSpan {
    pub value: Value,
    pub span: Option<SourceSpan>,
}
impl From<Value> for ValueWithSpan {
    fn from(value: Value) -> Self {
        Self { value, span: None }
    }
}
impl ValueWithSpan {
    pub fn into_string(self) -> Option<String> {
        match self.value {
            Value::String(s) => Some(s),
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct DataType {
    pub name: String,
    pub precision: Option<u64>,
    pub scale: Option<i64>,
    pub unsigned: bool,
    pub time_zone: Option<bool>,
    pub span: SourceSpan,
}
impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)?;
        if let Some(p) = self.precision {
            write!(f, "({p}")?;
            if let Some(s) = self.scale {
                write!(f, ", {s}")?;
            }
            f.write_str(")")?;
        }
        if self.unsigned {
            f.write_str(" UNSIGNED")?;
        }
        if let Some(with_zone) = self.time_zone {
            f.write_str(if with_zone {
                " WITH TIME ZONE"
            } else {
                " WITHOUT TIME ZONE"
            })?;
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq)]
pub struct TypedString {
    pub data_type: DataType,
    pub value: ValueWithSpan,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ColumnDef {
    pub name: Ident,
    pub data_type: DataType,
    pub nullable: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinaryOperator {
    Plus,
    Minus,
    Multiply,
    Divide,
    IntegerDivide,
    Modulo,
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    And,
    Or,
    BitwiseAnd,
    BitwiseOr,
    BitwiseXor,
    PGBitwiseShiftLeft,
    PGBitwiseShiftRight,
    StringConcat,
    PGRegexMatch,
    PGRegexIMatch,
    PGRegexNotMatch,
    PGRegexNotIMatch,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnaryOperator {
    Plus,
    Minus,
    Not,
    BitwiseNot,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DateTimeField {
    Year,
    Month,
    Day,
    Week,
    IsoWeek,
    Hour,
    Minute,
    Second,
    Quarter,
    Dow,
    Doy,
    Isodow,
    Epoch,
    Millisecond,
    Microsecond,
}
impl DateTimeField {
    pub const fn as_sql_str(self) -> &'static str {
        match self {
            Self::Year => "YEAR",
            Self::Month => "MONTH",
            Self::Day => "DAY",
            Self::Week => "WEEK",
            Self::IsoWeek => "ISOWEEK",
            Self::Hour => "HOUR",
            Self::Minute => "MINUTE",
            Self::Second => "SECOND",
            Self::Quarter => "QUARTER",
            Self::Dow => "DOW",
            Self::Doy => "DOY",
            Self::Isodow => "ISODOW",
            Self::Epoch => "EPOCH",
            Self::Millisecond => "MILLISECOND",
            Self::Microsecond => "MICROSECOND",
        }
    }
}

impl fmt::Display for DateTimeField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_sql_str())
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CastKind {
    Cast,
    TryCast,
    DoubleColon,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum TrimWhereField {
    Both,
    Leading,
    Trailing,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Interval {
    pub value: Box<Expr>,
    pub leading_field: Option<DateTimeField>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct ExprWithAlias {
    pub expr: Expr,
    pub alias: Option<Ident>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct CaseWhen {
    pub condition: Expr,
    pub result: Expr,
}
#[derive(Clone, Debug, PartialEq)]
pub enum InTarget {
    Quantified(BinaryOperator, Box<Query>),
    QuantifiedArray(BinaryOperator, Box<Expr>),
    List(Vec<Expr>),
    Subquery(Box<Query>),
}
#[derive(Clone, Debug, PartialEq)]
pub enum Subscript {
    Index {
        index: Expr,
    },
    Slice {
        lower_bound: Option<Box<Expr>>,
        upper_bound: Option<Box<Expr>>,
        stride: Option<Box<Expr>>,
    },
}

#[derive(Debug)]
pub struct Expr {
    pub kind: ExprKind,
    pub span: Option<SourceSpan>,
}

impl Clone for Expr {
    #[stacksafe::stacksafe]
    fn clone(&self) -> Self {
        Self {
            kind: self.kind.clone(),
            span: self.span,
        }
    }
}

// A flat sequence of infix operators builds a left-deep tree.
impl Drop for Expr {
    #[stacksafe::stacksafe]
    fn drop(&mut self) {
        drop(std::mem::replace(
            &mut self.kind,
            ExprKind::Tuple(Vec::new()),
        ));
    }
}

impl PartialEq for Expr {
    #[stacksafe::stacksafe]
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
    }
}

impl From<ExprKind> for Expr {
    fn from(kind: ExprKind) -> Self {
        Self { kind, span: None }
    }
}

macro_rules! impl_ast_function_children {
    ($name:ident, $iter:ident, $deref:ident $(, $mutable:ident)?) => {
        /// Visits every direct child expression within this function call (arguments,
        /// `ORDER BY`/`LIMIT` clauses, `WITHIN GROUP`, `FILTER`, and inline `OVER` spec).
        pub fn $name<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Expr) -> Result<(), E>,
        ) -> Result<(), E> {
            if let FunctionArguments::List(list) = & $($mutable)? self.args {
                for arg in list.args.$iter() {
                    let (FunctionArg::Named { arg, .. } | FunctionArg::Unnamed(arg)) = arg;
                    if let FunctionArgExpr::Expr(e) = arg {
                        visit(e)?;
                    }
                }
                for clause in list.clauses.$iter() {
                    match clause {
                        FunctionArgumentClause::OrderBy(keys) => {
                            for key in keys.$iter() {
                                visit(& $($mutable)? key.expr)?;
                            }
                        }
                        FunctionArgumentClause::Limit(e) => visit(e)?,
                        FunctionArgumentClause::NullTreatment(_) => {}
                    }
                }
            }
            for key in self.within_group.$iter() {
                visit(& $($mutable)? key.expr)?;
            }
            if let Some(filter) = self.filter.$deref() {
                visit(filter)?;
            }
            if let Some(WindowType::WindowSpec(spec)) = & $($mutable)? self.over {
                for e in spec.partition_by.$iter() {
                    visit(e)?;
                }
                for key in spec.order_by.$iter() {
                    visit(& $($mutable)? key.expr)?;
                }
                if let Some(frame) = & $($mutable)? spec.window_frame {
                    if let WindowFrameBound::Preceding(Some(e))
                    | WindowFrameBound::Following(Some(e)) = & $($mutable)? frame.start_bound
                    {
                        visit(e)?;
                    }
                    if let Some(
                        WindowFrameBound::Preceding(Some(e))
                        | WindowFrameBound::Following(Some(e)),
                    ) = & $($mutable)? frame.end_bound
                    {
                        visit(e)?;
                    }
                }
            }
            Ok(())
        }
    };
}

impl Function {
    impl_ast_function_children!(try_for_each_child, iter, as_deref);
    impl_ast_function_children!(try_for_each_child_mut, iter_mut, as_deref_mut, mut);
}

macro_rules! impl_ast_expr_children {
    ($name:ident, $iter:ident, $deref:ident $(, $mutable:ident)?) => {
        /// Visits every direct child expression within the same lexical scope
        /// (excluding nested [`Query`] subqueries).
        pub fn $name<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Self) -> Result<(), E>,
        ) -> Result<(), E> {
            match & $($mutable)? self.kind {
                ExprKind::Identifier(_)
                | ExprKind::CompoundIdentifier(_)
                | ExprKind::Value(_)
                | ExprKind::TypedString(_)
                | ExprKind::Subquery(_)
                | ExprKind::Exists { .. } => Ok(()),
                ExprKind::Nested(e)
                | ExprKind::IsNotNull(e)
                | ExprKind::IsNull(e)
                | ExprKind::UnaryOp { expr: e, .. }
                | ExprKind::Cast { expr: e, .. }
                | ExprKind::Extract { expr: e, .. }
                | ExprKind::Floor { expr: e, .. }
                | ExprKind::Ceil { expr: e, .. } => visit(e),
                ExprKind::Interval(iv) => visit(& $($mutable)? iv.value),
                ExprKind::IsDistinctFrom(l, r)
                | ExprKind::IsNotDistinctFrom(l, r)
                | ExprKind::BinaryOp {
                    left: l, right: r, ..
                }
                | ExprKind::AtTimeZone {
                    timestamp: l,
                    time_zone: r,
                }
                | ExprKind::Position { expr: l, r#in: r } => {
                    visit(l)?;
                    visit(r)
                }
                ExprKind::Between {
                    expr, low, high, ..
                } => {
                    visit(expr)?;
                    visit(low)?;
                    visit(high)
                }
                ExprKind::Like {
                    expr,
                    pattern,
                    escape_char,
                    ..
                }
                | ExprKind::ILike {
                    expr,
                    pattern,
                    escape_char,
                    ..
                } => {
                    visit(expr)?;
                    visit(pattern)?;
                    if let Some(esc) = escape_char.$deref() {
                        visit(esc)?;
                    }
                    Ok(())
                }
                ExprKind::Trim {
                    expr, characters, ..
                } => {
                    visit(expr)?;
                    if let Some(chars) = characters.$deref() {
                        visit(chars)?;
                    }
                    Ok(())
                }
                ExprKind::Substring {
                    expr,
                    substring_from,
                    substring_for,
                } => {
                    visit(expr)?;
                    if let Some(from) = substring_from.$deref() {
                        visit(from)?;
                    }
                    if let Some(for_len) = substring_for.$deref() {
                        visit(for_len)?;
                    }
                    Ok(())
                }
                ExprKind::Tuple(items) | ExprKind::Array(items) => items.$iter().try_for_each(visit),
                ExprKind::Map(entries) => {
                    for (k, v) in entries.$iter() {
                        visit(k)?;
                        visit(v)?;
                    }
                    Ok(())
                }
                ExprKind::In { expr, target, .. } => {
                    visit(expr)?;
                    match target {
                        InTarget::List(items) => items.$iter().try_for_each(visit),
                        InTarget::QuantifiedArray(_, arr) => visit(arr),
                        InTarget::Subquery(_) | InTarget::Quantified(_, _) => Ok(()),
                    }
                }
                ExprKind::CompoundFieldAccess { root, access_chain } => {
                    visit(root)?;
                    for sub in access_chain.$iter() {
                        match sub {
                            Subscript::Index { index } => visit(index)?,
                            Subscript::Slice {
                                lower_bound,
                                upper_bound,
                                stride,
                            } => {
                                if let Some(e) = lower_bound.$deref() {
                                    visit(e)?;
                                }
                                if let Some(e) = upper_bound.$deref() {
                                    visit(e)?;
                                }
                                if let Some(e) = stride.$deref() {
                                    visit(e)?;
                                }
                            }
                        }
                    }
                    Ok(())
                }
                ExprKind::Case {
                    operand,
                    conditions,
                    else_result,
                } => {
                    if let Some(op) = operand.$deref() {
                        visit(op)?;
                    }
                    for cw in conditions.$iter() {
                        visit(& $($mutable)? cw.condition)?;
                        visit(& $($mutable)? cw.result)?;
                    }
                    if let Some(el) = else_result.$deref() {
                        visit(el)?;
                    }
                    Ok(())
                }
                ExprKind::Function(func) => func.$name(visit),
                ExprKind::GroupingSets(groups)
                | ExprKind::Cube(groups)
                | ExprKind::Rollup(groups) => {
                    for row in groups.$iter() {
                        for e in row.$iter() {
                            visit(e)?;
                        }
                    }
                    Ok(())
                }
            }
        }
    };
}

impl Expr {
    impl_ast_expr_children!(try_for_each_child, iter, as_deref);
    impl_ast_expr_children!(try_for_each_child_mut, iter_mut, as_deref_mut, mut);

    /// Returns the nested [`Query`] if this expression directly owns a subquery.
    pub fn subquery(&self) -> Option<&Query> {
        match &self.kind {
            ExprKind::Subquery(q)
            | ExprKind::Exists { subquery: q, .. }
            | ExprKind::In {
                target: InTarget::Subquery(q) | InTarget::Quantified(_, q),
                ..
            } => Some(q),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum ExprKind {
    Identifier(Ident),
    CompoundIdentifier(Vec<Ident>),
    Value(ValueWithSpan),
    TypedString(TypedString),
    Nested(Box<Expr>),
    Tuple(Vec<Expr>),
    Array(Vec<Expr>),
    Map(Vec<(Expr, Expr)>),
    Subquery(Box<Query>),
    Exists {
        subquery: Box<Query>,
        negated: bool,
    },
    Between {
        expr: Box<Expr>,
        low: Box<Expr>,
        high: Box<Expr>,
        negated: bool,
    },
    In {
        expr: Box<Expr>,
        target: InTarget,
        negated: bool,
    },
    IsNotNull(Box<Expr>),
    IsNull(Box<Expr>),
    IsDistinctFrom(Box<Expr>, Box<Expr>),
    IsNotDistinctFrom(Box<Expr>, Box<Expr>),
    Like {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape_char: Option<Box<Expr>>,
        negated: bool,
    },
    ILike {
        expr: Box<Expr>,
        pattern: Box<Expr>,
        escape_char: Option<Box<Expr>>,
        negated: bool,
    },
    BinaryOp {
        left: Box<Expr>,
        op: BinaryOperator,
        right: Box<Expr>,
    },
    UnaryOp {
        op: UnaryOperator,
        expr: Box<Expr>,
    },
    Cast {
        expr: Box<Expr>,
        data_type: DataType,
        kind: CastKind,
    },
    AtTimeZone {
        timestamp: Box<Expr>,
        time_zone: Box<Expr>,
    },
    CompoundFieldAccess {
        root: Box<Expr>,
        access_chain: Vec<Subscript>,
    },
    Case {
        operand: Option<Box<Expr>>,
        conditions: Vec<CaseWhen>,
        else_result: Option<Box<Expr>>,
    },
    Interval(Interval),
    Extract {
        field: DateTimeField,
        expr: Box<Expr>,
    },
    Floor {
        expr: Box<Expr>,
        field: Option<DateTimeField>,
    },
    Ceil {
        expr: Box<Expr>,
        field: Option<DateTimeField>,
    },
    Position {
        expr: Box<Expr>,
        r#in: Box<Expr>,
    },
    Trim {
        expr: Box<Expr>,
        trim_where: Option<TrimWhereField>,
        characters: Option<Box<Expr>>,
    },
    Substring {
        expr: Box<Expr>,
        substring_from: Option<Box<Expr>>,
        substring_for: Option<Box<Expr>>,
    },
    Function(Box<Function>),
    GroupingSets(Vec<Vec<Expr>>),
    Cube(Vec<Vec<Expr>>),
    Rollup(Vec<Vec<Expr>>),
}

#[derive(Clone, Debug, PartialEq)]
pub enum FunctionArgExpr {
    Expr(Expr),
    Wildcard,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FunctionArgOperator {
    RightArrow,
    Assignment,
}
#[derive(Clone, Debug, PartialEq)]
pub enum FunctionArg {
    Unnamed(FunctionArgExpr),
    Named {
        name: Ident,
        arg: FunctionArgExpr,
        operator: FunctionArgOperator,
    },
}
#[derive(Clone, Debug, PartialEq)]
pub enum FunctionArguments {
    None,
    List(FunctionArgumentList),
}
#[derive(Clone, Debug, PartialEq)]
pub struct FunctionArgumentList {
    pub args: Vec<FunctionArg>,
    pub duplicate_treatment: Option<DuplicateTreatment>,
    pub clauses: Vec<FunctionArgumentClause>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DuplicateTreatment {
    All,
    Distinct,
}
#[derive(Clone, Debug, PartialEq)]
pub enum FunctionArgumentClause {
    OrderBy(Vec<OrderByExpr>),
    Limit(Expr),
    NullTreatment(NullTreatment),
}
#[derive(Clone, Debug, PartialEq)]
pub struct Function {
    pub name: ObjectName,
    pub args: FunctionArguments,
    pub within_group: Vec<OrderByExpr>,
    pub filter: Option<Box<Expr>>,
    pub null_treatment: Option<NullTreatment>,
    pub over: Option<WindowType>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum NullTreatment {
    IgnoreNulls,
    RespectNulls,
}
#[derive(Clone, Debug, PartialEq)]
pub enum WindowType {
    NamedWindow(Ident),
    WindowSpec(WindowSpec),
}
#[derive(Clone, Debug, PartialEq)]
pub struct WindowSpec {
    pub window_name: Option<Ident>,
    pub partition_by: Vec<Expr>,
    pub order_by: Vec<OrderByExpr>,
    pub window_frame: Option<WindowFrame>,
}
#[derive(Clone, Debug, PartialEq)]
pub struct WindowFrame {
    pub units: WindowFrameUnits,
    pub start_bound: WindowFrameBound,
    pub end_bound: Option<WindowFrameBound>,
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum WindowFrameUnits {
    Rows,
    Range,
    Groups,
}
#[derive(Clone, Debug, PartialEq)]
pub enum WindowFrameBound {
    CurrentRow,
    Preceding(Option<Box<Expr>>),
    Following(Option<Box<Expr>>),
}

impl PartialEq for Ident {
    fn eq(&self, rhs: &Self) -> bool {
        self.value == rhs.value && self.quote_style == rhs.quote_style
    }
}

impl PartialEq for ValueWithSpan {
    fn eq(&self, rhs: &Self) -> bool {
        self.value == rhs.value
    }
}

impl PartialEq for DataType {
    fn eq(&self, rhs: &Self) -> bool {
        self.name == rhs.name
            && self.precision == rhs.precision
            && self.scale == rhs.scale
            && self.unsigned == rhs.unsigned
            && self.time_zone == rhs.time_zone
    }
}

impl Eq for Ident {}
