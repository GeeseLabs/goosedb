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

use super::OrderByExpr;
use super::Query;
use crate::SourceSpan;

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
    SingleQuotedString(String),
    EscapedStringLiteral(String),
    HexStringLiteral(String),
    Boolean(bool),
    Null,
    Placeholder(String),
    DollarQuotedString(String),
}
impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Number(s) | Self::Placeholder(s) => f.write_str(s),
            Self::Null => f.write_str("NULL"),
            Self::Boolean(b) => f.write_str(if *b { "true" } else { "false" }),
            Self::SingleQuotedString(s)
            | Self::EscapedStringLiteral(s)
            | Self::DollarQuotedString(s) => write!(f, "'{}'", s.replace('\'', "''")),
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
            Value::SingleQuotedString(s)
            | Value::EscapedStringLiteral(s)
            | Value::DollarQuotedString(s) => Some(s),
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
    Arrow,
    LongArrow,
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
    NoDateTime,
    DayOfYear,
    DayOfWeek,
    Milliseconds,
    Microseconds,
}
impl fmt::Display for DateTimeField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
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
    List(Vec<Expr>),
    Subquery(Box<Query>),
}
#[derive(Clone, Debug, PartialEq)]
pub enum AccessExpr {
    Dot(Expr),
    Subscript(Subscript),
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

#[derive(Clone, Debug, PartialEq)]
pub enum ExprKind {
    Identifier(Ident),
    CompoundIdentifier(Vec<Ident>),
    Value(ValueWithSpan),
    TypedString(TypedString),
    Nested(Box<Expr>),
    Tuple(Vec<Expr>),
    Array(Vec<Expr>),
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
        access_chain: Vec<AccessExpr>,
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
        field: DateTimeField,
    },
    Ceil {
        expr: Box<Expr>,
        field: DateTimeField,
    },
    Position {
        expr: Box<Expr>,
        r#in: Box<Expr>,
    },
    Trim {
        expr: Box<Expr>,
        trim_where: Option<TrimWhereField>,
        trim_what: Option<Box<Expr>>,
        trim_characters: Option<Vec<Expr>>,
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
    Equals,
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
#[derive(Clone, Debug)]
pub struct Function {
    pub name: ObjectName,
    pub args: FunctionArguments,
    pub within_group: Vec<OrderByExpr>,
    pub filter: Option<Box<Expr>>,
    pub null_treatment: Option<NullTreatment>,
    pub over: Option<WindowType>,
    pub window_name: String,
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

impl PartialEq for Function {
    fn eq(&self, rhs: &Self) -> bool {
        self.name == rhs.name
            && self.args == rhs.args
            && self.within_group == rhs.within_group
            && self.filter == rhs.filter
            && self.null_treatment == rhs.null_treatment
            && self.over == rhs.over
    }
}
impl Eq for Ident {}
