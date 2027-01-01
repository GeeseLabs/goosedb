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

//! Canonical SQL AST [`fmt::Display`] implementations for expressions, functions, and clauses.

use std::fmt;

use stacksafe::stacksafe;

use crate::ast::BinaryOperator;
use crate::ast::CastKind;
use crate::ast::DuplicateTreatment;
use crate::ast::Expr;
use crate::ast::ExprKind;
use crate::ast::Function;
use crate::ast::FunctionArg;
use crate::ast::FunctionArgExpr;
use crate::ast::FunctionArgOperator;
use crate::ast::FunctionArgumentClause;
use crate::ast::FunctionArguments;
use crate::ast::InTarget;
use crate::ast::NullTreatment;
use crate::ast::OrderByExpr;
use crate::ast::OrderBySort;
use crate::ast::Subscript;
use crate::ast::TrimWhereField;
use crate::ast::UnaryOperator;
use crate::ast::WindowFrameBound;
use crate::ast::WindowFrameUnits;
use crate::ast::WindowType;

impl fmt::Display for BinaryOperator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Plus => "+",
            Self::Minus => "-",
            Self::Multiply => "*",
            Self::Divide => "/",
            Self::IntegerDivide => "DIV",
            Self::Modulo => "%",
            Self::Eq => "=",
            Self::NotEq => "<>",
            Self::Lt => "<",
            Self::LtEq => "<=",
            Self::Gt => ">",
            Self::GtEq => ">=",
            Self::And => "AND",
            Self::Or => "OR",
            Self::BitwiseAnd => "&",
            Self::BitwiseOr => "|",
            Self::BitwiseXor => "^",
            Self::PGBitwiseShiftLeft => "<<",
            Self::PGBitwiseShiftRight => ">>",
            Self::StringConcat => "||",
            Self::PGRegexMatch => "~",
            Self::PGRegexIMatch => "~*",
            Self::PGRegexNotMatch => "!~",
            Self::PGRegexNotIMatch => "!~*",
        })
    }
}

impl fmt::Display for TrimWhereField {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Both => "BOTH",
            Self::Leading => "LEADING",
            Self::Trailing => "TRAILING",
        })
    }
}

impl fmt::Display for NullTreatment {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::IgnoreNulls => "IGNORE NULLS",
            Self::RespectNulls => "RESPECT NULLS",
        })
    }
}

impl fmt::Display for OrderByExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.expr)?;
        if let Some(sort) = self.options.sort {
            f.write_str(match sort {
                OrderBySort::Asc => " ASC",
                OrderBySort::Desc => " DESC",
            })?;
        }
        if let Some(nulls_first) = self.options.nulls_first {
            f.write_str(if nulls_first {
                " NULLS FIRST"
            } else {
                " NULLS LAST"
            })?;
        }
        Ok(())
    }
}

impl fmt::Display for FunctionArgExpr {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Wildcard => f.write_str("*"),
            Self::Expr(e) => write!(f, "{e}"),
        }
    }
}

impl fmt::Display for FunctionArg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unnamed(expr) => write!(f, "{expr}"),
            Self::Named {
                name,
                arg,
                operator,
            } => {
                let op = match operator {
                    FunctionArgOperator::RightArrow => " => ",
                    FunctionArgOperator::Assignment => " := ",
                };
                write!(f, "{name}{op}{arg}")
            }
        }
    }
}

impl fmt::Display for WindowFrameBound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::CurrentRow => f.write_str("CURRENT ROW"),
            Self::Preceding(None) => f.write_str("UNBOUNDED PRECEDING"),
            Self::Following(None) => f.write_str("UNBOUNDED FOLLOWING"),
            Self::Preceding(Some(expr)) => write!(f, "{expr} PRECEDING"),
            Self::Following(Some(expr)) => write!(f, "{expr} FOLLOWING"),
        }
    }
}

impl fmt::Display for WindowType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NamedWindow(name) => write!(f, "OVER {name}"),
            Self::WindowSpec(spec) => {
                f.write_str("OVER (")?;
                let mut need_space = false;
                if let Some(name) = &spec.window_name {
                    write!(f, "{name}")?;
                    need_space = true;
                }
                if !spec.partition_by.is_empty() {
                    if need_space {
                        f.write_str(" ")?;
                    }
                    f.write_str("PARTITION BY ")?;
                    fmt_expr_list(f, &spec.partition_by)?;
                    need_space = true;
                }
                if !spec.order_by.is_empty() {
                    if need_space {
                        f.write_str(" ")?;
                    }
                    f.write_str("ORDER BY ")?;
                    fmt_order_by_list(f, &spec.order_by)?;
                    need_space = true;
                }
                if let Some(frame) = &spec.window_frame {
                    if need_space {
                        f.write_str(" ")?;
                    }
                    f.write_str(match frame.units {
                        WindowFrameUnits::Rows => "ROWS ",
                        WindowFrameUnits::Range => "RANGE ",
                        WindowFrameUnits::Groups => "GROUPS ",
                    })?;
                    if let Some(end) = &frame.end_bound {
                        write!(f, "BETWEEN {} AND {end}", frame.start_bound)?;
                    } else {
                        write!(f, "{}", frame.start_bound)?;
                    }
                }
                f.write_str(")")
            }
        }
    }
}

impl fmt::Display for Function {
    #[stacksafe]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.name.0.as_slice() {
            [id] if id.quote_style.is_none() && self.over.is_none() => {
                f.write_str(&id.value.to_ascii_uppercase())?;
            }
            _ => {
                write!(f, "{}", self.name)?;
            }
        }
        if let FunctionArguments::List(list) = &self.args {
            f.write_str("(")?;
            if let Some(dup) = list.duplicate_treatment {
                f.write_str(match dup {
                    DuplicateTreatment::All => "ALL ",
                    DuplicateTreatment::Distinct => "DISTINCT ",
                })?;
            }
            for (i, arg) in list.args.iter().enumerate() {
                if i > 0 {
                    f.write_str(", ")?;
                }
                write!(f, "{arg}")?;
            }
            for clause in &list.clauses {
                match clause {
                    FunctionArgumentClause::OrderBy(keys) => {
                        f.write_str(" ORDER BY ")?;
                        fmt_order_by_list(f, keys)?;
                    }
                    FunctionArgumentClause::Limit(expr) => write!(f, " LIMIT {expr}")?,
                    FunctionArgumentClause::NullTreatment(nt) => write!(f, " {nt}")?,
                }
            }
            f.write_str(")")?;
        }
        if !self.within_group.is_empty() {
            f.write_str(" WITHIN GROUP (ORDER BY ")?;
            fmt_order_by_list(f, &self.within_group)?;
            f.write_str(")")?;
        }
        if let Some(filter) = &self.filter {
            write!(f, " FILTER (WHERE {filter})")?;
        }
        if let Some(nt) = &self.null_treatment {
            write!(f, " {nt}")?;
        }
        if let Some(over) = &self.over {
            write!(f, " {over}")?;
        }
        Ok(())
    }
}

impl fmt::Display for Expr {
    #[stacksafe]
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.kind {
            ExprKind::Identifier(id) => write!(f, "{id}"),
            ExprKind::CompoundIdentifier(ids) => {
                for (i, id) in ids.iter().enumerate() {
                    if i > 0 {
                        f.write_str(".")?;
                    }
                    write!(f, "{id}")?;
                }
                Ok(())
            }
            ExprKind::Value(v) => write!(f, "{}", v.value),
            ExprKind::TypedString(ts) => write!(f, "{} {}", ts.data_type, ts.value.value),
            ExprKind::Nested(inner) => write!(f, "({inner})"),
            ExprKind::Tuple(items) => {
                f.write_str("(")?;
                fmt_expr_list(f, items)?;
                f.write_str(")")
            }
            ExprKind::Array(items) => {
                f.write_str("[")?;
                fmt_expr_list(f, items)?;
                f.write_str("]")
            }
            ExprKind::Map(entries) => {
                f.write_str("{")?;
                for (i, (k, v)) in entries.iter().enumerate() {
                    if i > 0 {
                        f.write_str(", ")?;
                    }
                    write!(f, "{k}: {v}")?;
                }
                f.write_str("}")
            }
            ExprKind::Between {
                expr,
                low,
                high,
                negated,
            } => write!(
                f,
                "{expr}{} BETWEEN {low} AND {high}",
                if *negated { " NOT" } else { "" }
            ),
            ExprKind::In {
                expr,
                target,
                negated,
            } => match target {
                InTarget::List(items) => {
                    write!(f, "{expr}{} IN (", if *negated { " NOT" } else { "" })?;
                    fmt_expr_list(f, items)?;
                    f.write_str(")")
                }
                InTarget::QuantifiedArray(op, arr) => write!(
                    f,
                    "{expr} {op}{}({arr})",
                    if *negated { " ALL " } else { " ANY " }
                ),
                InTarget::Subquery(_) => write!(
                    f,
                    "{expr}{} IN (<subquery>)",
                    if *negated { " NOT" } else { "" }
                ),
                InTarget::Quantified(op, _) => write!(
                    f,
                    "{expr} {op}{}(<subquery>)",
                    if *negated { " ALL " } else { " ANY " }
                ),
            },
            ExprKind::IsNull(inner) => write!(f, "{inner} IS NULL"),
            ExprKind::IsNotNull(inner) => write!(f, "{inner} IS NOT NULL"),
            ExprKind::IsDistinctFrom(left, right) => {
                write!(f, "{left} IS DISTINCT FROM {right}")
            }
            ExprKind::IsNotDistinctFrom(left, right) => {
                write!(f, "{left} IS NOT DISTINCT FROM {right}")
            }
            ExprKind::Like {
                expr,
                pattern,
                escape_char,
                negated,
            } => fmt_like(f, expr, pattern, escape_char.as_deref(), *negated, "LIKE"),
            ExprKind::ILike {
                expr,
                pattern,
                escape_char,
                negated,
            } => fmt_like(f, expr, pattern, escape_char.as_deref(), *negated, "ILIKE"),
            ExprKind::BinaryOp { left, op, right } => write!(f, "{left} {op} {right}"),
            ExprKind::UnaryOp { op, expr } => match op {
                UnaryOperator::Plus => write!(f, "+{expr}"),
                UnaryOperator::Minus => {
                    f.write_str("-")?;
                    if matches!(
                        expr.kind,
                        ExprKind::UnaryOp {
                            op: UnaryOperator::Minus,
                            ..
                        }
                    ) {
                        f.write_str(" ")?;
                    }
                    write!(f, "{expr}")
                }
                UnaryOperator::BitwiseNot => write!(f, "~{expr}"),
                UnaryOperator::Not => write!(f, "NOT {expr}"),
            },
            ExprKind::Cast {
                expr,
                data_type,
                kind,
            } => match kind {
                CastKind::DoubleColon => write!(f, "{expr}::{data_type}"),
                CastKind::Cast => write!(f, "CAST({expr} AS {data_type})"),
                CastKind::TryCast => write!(f, "TRY_CAST({expr} AS {data_type})"),
            },
            ExprKind::AtTimeZone {
                timestamp,
                time_zone,
            } => write!(f, "{timestamp} AT TIME ZONE {time_zone}"),
            ExprKind::CompoundFieldAccess { root, access_chain } => {
                write!(f, "{root}")?;
                for access in access_chain {
                    match access {
                        Subscript::Index { index } => write!(f, "[{index}]")?,
                        Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        } => {
                            f.write_str("[")?;
                            if let Some(lo) = lower_bound {
                                write!(f, "{lo}")?;
                            }
                            f.write_str(":")?;
                            if let Some(hi) = upper_bound {
                                write!(f, "{hi}")?;
                            }
                            if let Some(st) = stride {
                                write!(f, ":{st}")?;
                            }
                            f.write_str("]")?;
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
                f.write_str("CASE")?;
                if let Some(op) = operand {
                    write!(f, " {op}")?;
                }
                for cw in conditions {
                    write!(f, " WHEN {} THEN {}", cw.condition, cw.result)?;
                }
                if let Some(el) = else_result {
                    write!(f, " ELSE {el}")?;
                }
                f.write_str(" END")
            }
            ExprKind::Interval(iv) => {
                write!(f, "INTERVAL {}", iv.value)?;
                if let Some(unit) = iv.leading_field {
                    write!(f, " {unit}")?;
                }
                Ok(())
            }
            ExprKind::Extract { field, expr } => write!(f, "EXTRACT({field} FROM {expr})"),
            ExprKind::Floor { expr, field } => {
                write!(f, "FLOOR({expr}")?;
                if let Some(unit) = field {
                    write!(f, " TO {unit}")?;
                }
                f.write_str(")")
            }
            ExprKind::Ceil { expr, field } => {
                write!(f, "CEIL({expr}")?;
                if let Some(unit) = field {
                    write!(f, " TO {unit}")?;
                }
                f.write_str(")")
            }
            ExprKind::Position { expr, r#in: hay } => write!(f, "POSITION({expr} IN {hay})"),
            ExprKind::Trim {
                expr,
                trim_where,
                characters,
            } => {
                f.write_str("TRIM(")?;
                if let Some(where_field) = trim_where {
                    write!(f, "{where_field} ")?;
                    if let Some(chars) = characters {
                        write!(f, "{chars} ")?;
                    }
                    write!(f, "FROM {expr})")
                } else {
                    write!(f, "{expr}")?;
                    if let Some(chars) = characters {
                        write!(f, ", {chars}")?;
                    }
                    f.write_str(")")
                }
            }
            ExprKind::Substring {
                expr,
                substring_from,
                substring_for,
            } => {
                write!(f, "SUBSTRING({expr}")?;
                if let Some(from) = substring_from {
                    write!(f, ", {from}")?;
                    if let Some(for_len) = substring_for {
                        write!(f, ", {for_len}")?;
                    }
                } else if let Some(for_len) = substring_for {
                    write!(f, " FOR {for_len}")?;
                }
                f.write_str(")")
            }
            ExprKind::Function(func) => write!(f, "{func}"),
            ExprKind::Subquery(_) => f.write_str("(<subquery>)"),
            ExprKind::Exists { negated, .. } => {
                write!(
                    f,
                    "{}EXISTS (<subquery>)",
                    if *negated { "NOT " } else { "" }
                )
            }
            ExprKind::GroupingSets(groups) => fmt_grouping(f, "GROUPING SETS", groups),
            ExprKind::Cube(groups) => fmt_grouping(f, "CUBE", groups),
            ExprKind::Rollup(groups) => fmt_grouping(f, "ROLLUP", groups),
        }
    }
}

fn fmt_expr_list(f: &mut fmt::Formatter<'_>, items: &[Expr]) -> fmt::Result {
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{item}")?;
    }
    Ok(())
}

fn fmt_order_by_list(f: &mut fmt::Formatter<'_>, keys: &[OrderByExpr]) -> fmt::Result {
    for (i, key) in keys.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        write!(f, "{key}")?;
    }
    Ok(())
}

fn fmt_like(
    f: &mut fmt::Formatter<'_>,
    expr: &Expr,
    pattern: &Expr,
    escape_char: Option<&Expr>,
    negated: bool,
    keyword: &str,
) -> fmt::Result {
    write!(
        f,
        "{expr}{} {keyword} {pattern}",
        if negated { " NOT" } else { "" }
    )?;
    if let Some(esc) = escape_char {
        write!(f, " ESCAPE {esc}")?;
    }
    Ok(())
}

fn fmt_grouping(f: &mut fmt::Formatter<'_>, keyword: &str, groups: &[Vec<Expr>]) -> fmt::Result {
    write!(f, "{keyword}(")?;
    for (i, row) in groups.iter().enumerate() {
        if i > 0 {
            f.write_str(", ")?;
        }
        if row.len() == 1 {
            write!(f, "{}", row[0])?;
        } else {
            f.write_str("(")?;
            fmt_expr_list(f, row)?;
            f.write_str(")")?;
        }
    }
    f.write_str(")")
}
