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

//! Formats unaliased projection expressions from the user's raw SQL AST before
//! desugaring, type coercion, or constant folding.

use std::fmt::Write;

use stacksafe::stacksafe;

use crate::syntax::ast;
use crate::syntax::ast::BinaryOperator;
use crate::syntax::ast::CastKind;
use crate::syntax::ast::DateTimeField;
use crate::syntax::ast::DuplicateTreatment;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::Function;
use crate::syntax::ast::FunctionArg;
use crate::syntax::ast::FunctionArgExpr;
use crate::syntax::ast::FunctionArgOperator;
use crate::syntax::ast::FunctionArgumentClause;
use crate::syntax::ast::FunctionArguments;
use crate::syntax::ast::InTarget;
use crate::syntax::ast::NullTreatment;
use crate::syntax::ast::OrderByExpr;
use crate::syntax::ast::OrderBySort;
use crate::syntax::ast::Subscript;
use crate::syntax::ast::TrimWhereField;
use crate::syntax::ast::UnaryOperator;
use crate::syntax::ast::WindowFrameBound;
use crate::syntax::ast::WindowFrameUnits;
use crate::syntax::ast::WindowType;

/// Formats a raw SQL expression for use as an unaliased output column name.
/// Returns `None` when the caller should fall back to the bound IR `output_name()`.
pub(in crate::binder) fn format_unnamed_expr(expr: &SqlExpr) -> Option<String> {
    if matches!(expr.kind, ExprKind::Value(_)) {
        return None;
    }
    let mut out = String::new();
    write_expr(&mut out, expr)?;
    Some(out)
}

pub(super) fn format_window_function(func: &Function) -> String {
    let mut out = String::new();
    if write_function(&mut out, func).is_some() {
        out
    } else {
        func.name.to_string()
    }
}

#[stacksafe]
fn write_expr(out: &mut String, expr: &SqlExpr) -> Option<()> {
    match &expr.kind {
        ExprKind::Identifier(id) => {
            let _ = write!(out, "{id}");
        }
        ExprKind::CompoundIdentifier(ids) => {
            for (i, id) in ids.iter().enumerate() {
                if i > 0 {
                    out.push('.');
                }
                let _ = write!(out, "{id}");
            }
        }
        ExprKind::Value(v) => {
            let _ = write!(out, "{}", v.value);
        }
        ExprKind::TypedString(ts) => {
            write_data_type(out, &ts.data_type);
            out.push(' ');
            let _ = write!(out, "{}", ts.value.value);
        }
        ExprKind::Nested(inner) => {
            out.push('(');
            write_expr(out, inner)?;
            out.push(')');
        }
        ExprKind::Tuple(items) => {
            out.push('(');
            write_expr_list(out, items)?;
            out.push(')');
        }
        ExprKind::Array(items) => {
            out.push('[');
            write_expr_list(out, items)?;
            out.push(']');
        }
        ExprKind::Map(entries) => {
            out.push('{');
            for (i, (k, v)) in entries.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_expr(out, k)?;
                out.push_str(": ");
                write_expr(out, v)?;
            }
            out.push('}');
        }
        ExprKind::Between {
            expr,
            low,
            high,
            negated,
        } => {
            write_expr(out, expr)?;
            if *negated {
                out.push_str(" NOT");
            }
            out.push_str(" BETWEEN ");
            write_expr(out, low)?;
            out.push_str(" AND ");
            write_expr(out, high)?;
        }
        ExprKind::In {
            expr,
            target,
            negated,
        } => match target {
            InTarget::List(items) => {
                write_expr(out, expr)?;
                if *negated {
                    out.push_str(" NOT");
                }
                out.push_str(" IN (");
                write_expr_list(out, items)?;
                out.push(')');
            }
            InTarget::QuantifiedArray(op, arr) => {
                write_expr(out, expr)?;
                out.push(' ');
                out.push_str(match op {
                    BinaryOperator::Eq => "=",
                    BinaryOperator::NotEq => "<>",
                    BinaryOperator::Lt => "<",
                    BinaryOperator::LtEq => "<=",
                    BinaryOperator::Gt => ">",
                    BinaryOperator::GtEq => ">=",
                    _ => return None,
                });
                out.push_str(if *negated { " ALL (" } else { " ANY (" });
                write_expr(out, arr)?;
                out.push(')');
            }
            InTarget::Subquery(_) | InTarget::Quantified(..) => return None,
        },
        ExprKind::IsNull(inner) => {
            write_expr(out, inner)?;
            out.push_str(" IS NULL");
        }
        ExprKind::IsNotNull(inner) => {
            write_expr(out, inner)?;
            out.push_str(" IS NOT NULL");
        }
        ExprKind::IsDistinctFrom(left, right) => {
            write_expr(out, left)?;
            out.push_str(" IS DISTINCT FROM ");
            write_expr(out, right)?;
        }
        ExprKind::IsNotDistinctFrom(left, right) => {
            write_expr(out, left)?;
            out.push_str(" IS NOT DISTINCT FROM ");
            write_expr(out, right)?;
        }
        ExprKind::Like {
            expr,
            pattern,
            escape_char,
            negated,
        } => {
            write_like(out, expr, pattern, escape_char.as_deref(), *negated, "LIKE")?;
        }
        ExprKind::ILike {
            expr,
            pattern,
            escape_char,
            negated,
        } => {
            write_like(
                out,
                expr,
                pattern,
                escape_char.as_deref(),
                *negated,
                "ILIKE",
            )?;
        }
        ExprKind::BinaryOp { left, op, right } => {
            write_expr(out, left)?;
            out.push(' ');
            out.push_str(binary_op_str(*op));
            out.push(' ');
            write_expr(out, right)?;
        }
        ExprKind::UnaryOp { op, expr } => match op {
            UnaryOperator::Plus => {
                out.push('+');
                write_expr(out, expr)?;
            }
            UnaryOperator::Minus => {
                out.push('-');
                if matches!(
                    expr.kind,
                    ExprKind::UnaryOp {
                        op: UnaryOperator::Minus,
                        ..
                    }
                ) {
                    out.push(' ');
                }
                write_expr(out, expr)?;
            }
            UnaryOperator::BitwiseNot => {
                out.push('~');
                write_expr(out, expr)?;
            }
            UnaryOperator::Not => {
                out.push_str("NOT ");
                write_expr(out, expr)?;
            }
        },
        ExprKind::Cast {
            expr,
            data_type,
            kind,
        } => match kind {
            CastKind::DoubleColon => {
                write_expr(out, expr)?;
                out.push_str("::");
                write_data_type(out, data_type);
            }
            CastKind::Cast => {
                out.push_str("CAST(");
                write_expr(out, expr)?;
                out.push_str(" AS ");
                write_data_type(out, data_type);
                out.push(')');
            }
            CastKind::TryCast => {
                out.push_str("TRY_CAST(");
                write_expr(out, expr)?;
                out.push_str(" AS ");
                write_data_type(out, data_type);
                out.push(')');
            }
        },
        ExprKind::AtTimeZone {
            timestamp,
            time_zone,
        } => {
            write_expr(out, timestamp)?;
            out.push_str(" AT TIME ZONE ");
            write_expr(out, time_zone)?;
        }
        ExprKind::CompoundFieldAccess { root, access_chain } => {
            write_expr(out, root)?;
            for access in access_chain {
                match access {
                    Subscript::Index { index } => {
                        out.push('[');
                        write_expr(out, index)?;
                        out.push(']');
                    }
                    Subscript::Slice {
                        lower_bound,
                        upper_bound,
                        stride,
                    } => {
                        out.push('[');
                        if let Some(lo) = lower_bound {
                            write_expr(out, lo)?;
                        }
                        out.push(':');
                        if let Some(hi) = upper_bound {
                            write_expr(out, hi)?;
                        }
                        if let Some(st) = stride {
                            out.push(':');
                            write_expr(out, st)?;
                        }
                        out.push(']');
                    }
                }
            }
        }
        ExprKind::Case {
            operand,
            conditions,
            else_result,
        } => {
            out.push_str("CASE");
            if let Some(op) = operand {
                out.push(' ');
                write_expr(out, op)?;
            }
            for cw in conditions {
                out.push_str(" WHEN ");
                write_expr(out, &cw.condition)?;
                out.push_str(" THEN ");
                write_expr(out, &cw.result)?;
            }
            if let Some(el) = else_result {
                out.push_str(" ELSE ");
                write_expr(out, el)?;
            }
            out.push_str(" END");
        }
        ExprKind::Interval(iv) => {
            out.push_str("INTERVAL ");
            write_expr(out, &iv.value)?;
            if let Some(unit) = iv.leading_field {
                out.push(' ');
                out.push_str(datetime_field_str(unit));
            }
        }
        ExprKind::Extract { field, expr } => {
            out.push_str("EXTRACT(");
            out.push_str(datetime_field_str(*field));
            out.push_str(" FROM ");
            write_expr(out, expr)?;
            out.push(')');
        }
        ExprKind::Floor { expr, field } => {
            out.push_str("FLOOR(");
            write_expr(out, expr)?;
            if let Some(unit) = field {
                out.push_str(" TO ");
                out.push_str(datetime_field_str(*unit));
            }
            out.push(')');
        }
        ExprKind::Ceil { expr, field } => {
            out.push_str("CEIL(");
            write_expr(out, expr)?;
            if let Some(unit) = field {
                out.push_str(" TO ");
                out.push_str(datetime_field_str(*unit));
            }
            out.push(')');
        }
        ExprKind::Position { expr, r#in } => {
            out.push_str("POSITION(");
            write_expr(out, expr)?;
            out.push_str(" IN ");
            write_expr(out, r#in)?;
            out.push(')');
        }
        ExprKind::Trim {
            expr,
            trim_where,
            characters,
        } => {
            out.push_str("TRIM(");
            if let Some(where_field) = trim_where {
                out.push_str(match where_field {
                    TrimWhereField::Both => "BOTH",
                    TrimWhereField::Leading => "LEADING",
                    TrimWhereField::Trailing => "TRAILING",
                });
                out.push(' ');
                if let Some(chars) = characters {
                    write_expr(out, chars)?;
                    out.push(' ');
                }
                out.push_str("FROM ");
                write_expr(out, expr)?;
            } else {
                write_expr(out, expr)?;
                if let Some(chars) = characters {
                    out.push_str(", ");
                    write_expr(out, chars)?;
                }
            }
            out.push(')');
        }
        ExprKind::Substring {
            expr,
            substring_from,
            substring_for,
        } => {
            out.push_str("SUBSTRING(");
            write_expr(out, expr)?;
            if let Some(from) = substring_from {
                out.push_str(", ");
                write_expr(out, from)?;
                if let Some(for_len) = substring_for {
                    out.push_str(", ");
                    write_expr(out, for_len)?;
                }
            } else if let Some(for_len) = substring_for {
                out.push_str(" FOR ");
                write_expr(out, for_len)?;
            }
            out.push(')');
        }
        ExprKind::Function(func) => write_function(out, func)?,
        ExprKind::Subquery(_)
        | ExprKind::Exists { .. }
        | ExprKind::GroupingSets(_)
        | ExprKind::Cube(_)
        | ExprKind::Rollup(_) => return None,
    }
    Some(())
}

fn write_expr_list(out: &mut String, items: &[SqlExpr]) -> Option<()> {
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        write_expr(out, item)?;
    }
    Some(())
}

fn write_like(
    out: &mut String,
    expr: &SqlExpr,
    pattern: &SqlExpr,
    escape_char: Option<&SqlExpr>,
    negated: bool,
    keyword: &str,
) -> Option<()> {
    write_expr(out, expr)?;
    if negated {
        out.push_str(" NOT");
    }
    out.push(' ');
    out.push_str(keyword);
    out.push(' ');
    write_expr(out, pattern)?;
    if let Some(esc) = escape_char {
        out.push_str(" ESCAPE ");
        write_expr(out, esc)?;
    }
    Some(())
}

fn write_function(out: &mut String, func: &Function) -> Option<()> {
    match func.name.0.as_slice() {
        [id] if id.quote_style.is_none() && func.over.is_none() => {
            out.push_str(&id.value.to_ascii_uppercase())
        }
        _ => {
            let _ = write!(out, "{}", func.name);
        }
    }
    match &func.args {
        FunctionArguments::None => {}
        FunctionArguments::List(list) => {
            out.push('(');
            if let Some(dup) = list.duplicate_treatment {
                out.push_str(match dup {
                    DuplicateTreatment::All => "ALL ",
                    DuplicateTreatment::Distinct => "DISTINCT ",
                });
            }
            for (i, arg) in list.args.iter().enumerate() {
                if i > 0 {
                    out.push_str(", ");
                }
                write_function_arg(out, arg)?;
            }
            for clause in &list.clauses {
                match clause {
                    FunctionArgumentClause::OrderBy(keys) => {
                        out.push_str(" ORDER BY ");
                        write_order_by(out, keys)?;
                    }
                    FunctionArgumentClause::Limit(expr) => {
                        out.push_str(" LIMIT ");
                        write_expr(out, expr)?;
                    }
                    FunctionArgumentClause::NullTreatment(nt) => {
                        out.push(' ');
                        write_null_treatment(out, nt);
                    }
                }
            }
            out.push(')');
        }
    }
    if !func.within_group.is_empty() {
        out.push_str(" WITHIN GROUP (ORDER BY ");
        write_order_by(out, &func.within_group)?;
        out.push(')');
    }
    if let Some(filter) = &func.filter {
        out.push_str(" FILTER (WHERE ");
        write_expr(out, filter)?;
        out.push(')');
    }
    if let Some(nt) = &func.null_treatment {
        out.push(' ');
        write_null_treatment(out, nt);
    }
    if let Some(over) = &func.over {
        write_window_type(out, over)?;
    }
    Some(())
}

fn write_window_type(out: &mut String, over: &WindowType) -> Option<()> {
    match over {
        WindowType::NamedWindow(name) => {
            let _ = write!(out, " OVER {name}");
        }
        WindowType::WindowSpec(spec) => {
            out.push_str(" OVER (");
            let mut need_space = false;
            if let Some(name) = &spec.window_name {
                let _ = write!(out, "{name}");
                need_space = true;
            }
            if !spec.partition_by.is_empty() {
                if need_space {
                    out.push(' ');
                }
                out.push_str("PARTITION BY ");
                write_expr_list(out, &spec.partition_by)?;
                need_space = true;
            }
            if !spec.order_by.is_empty() {
                if need_space {
                    out.push(' ');
                }
                out.push_str("ORDER BY ");
                write_order_by(out, &spec.order_by)?;
                need_space = true;
            }
            if let Some(frame) = &spec.window_frame {
                if need_space {
                    out.push(' ');
                }
                out.push_str(match frame.units {
                    WindowFrameUnits::Rows => "ROWS ",
                    WindowFrameUnits::Range => "RANGE ",
                    WindowFrameUnits::Groups => "GROUPS ",
                });
                if let Some(end) = &frame.end_bound {
                    out.push_str("BETWEEN ");
                    write_window_frame_bound(out, &frame.start_bound)?;
                    out.push_str(" AND ");
                    write_window_frame_bound(out, end)?;
                } else {
                    write_window_frame_bound(out, &frame.start_bound)?;
                }
            }
            out.push(')');
        }
    }
    Some(())
}

fn write_window_frame_bound(out: &mut String, bound: &WindowFrameBound) -> Option<()> {
    match bound {
        WindowFrameBound::CurrentRow => out.push_str("CURRENT ROW"),
        WindowFrameBound::Preceding(None) => out.push_str("UNBOUNDED PRECEDING"),
        WindowFrameBound::Following(None) => out.push_str("UNBOUNDED FOLLOWING"),
        WindowFrameBound::Preceding(Some(expr)) => {
            write_expr(out, expr)?;
            out.push_str(" PRECEDING");
        }
        WindowFrameBound::Following(Some(expr)) => {
            write_expr(out, expr)?;
            out.push_str(" FOLLOWING");
        }
    }
    Some(())
}

fn write_function_arg(out: &mut String, arg: &FunctionArg) -> Option<()> {
    match arg {
        FunctionArg::Unnamed(expr) => write_function_arg_expr(out, expr),
        FunctionArg::Named {
            name,
            arg,
            operator,
        } => {
            let _ = write!(out, "{name}");
            out.push_str(match operator {
                FunctionArgOperator::RightArrow => " => ",
                FunctionArgOperator::Assignment => " := ",
            });
            write_function_arg_expr(out, arg)
        }
    }
}

fn write_function_arg_expr(out: &mut String, expr: &FunctionArgExpr) -> Option<()> {
    match expr {
        FunctionArgExpr::Wildcard => {
            out.push('*');
            Some(())
        }
        FunctionArgExpr::Expr(e) => write_expr(out, e),
    }
}

fn write_order_by(out: &mut String, keys: &[OrderByExpr]) -> Option<()> {
    for (i, key) in keys.iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        write_expr(out, &key.expr)?;
        if let Some(sort) = key.options.sort {
            out.push_str(match sort {
                OrderBySort::Asc => " ASC",
                OrderBySort::Desc => " DESC",
            });
        }
        if let Some(nulls_first) = key.options.nulls_first {
            out.push_str(if nulls_first {
                " NULLS FIRST"
            } else {
                " NULLS LAST"
            });
        }
    }
    Some(())
}

fn write_null_treatment(out: &mut String, nt: &NullTreatment) {
    out.push_str(match nt {
        NullTreatment::IgnoreNulls => "IGNORE NULLS",
        NullTreatment::RespectNulls => "RESPECT NULLS",
    });
}

fn write_data_type(out: &mut String, dt: &ast::DataType) {
    let _ = write!(out, "{dt}");
}

fn binary_op_str(op: BinaryOperator) -> &'static str {
    match op {
        BinaryOperator::Plus => "+",
        BinaryOperator::Minus => "-",
        BinaryOperator::Multiply => "*",
        BinaryOperator::Divide => "/",
        BinaryOperator::IntegerDivide => "DIV",
        BinaryOperator::Modulo => "%",
        BinaryOperator::Eq => "=",
        BinaryOperator::NotEq => "<>",
        BinaryOperator::Lt => "<",
        BinaryOperator::LtEq => "<=",
        BinaryOperator::Gt => ">",
        BinaryOperator::GtEq => ">=",
        BinaryOperator::And => "AND",
        BinaryOperator::Or => "OR",
        BinaryOperator::BitwiseAnd => "&",
        BinaryOperator::BitwiseOr => "|",
        BinaryOperator::BitwiseXor => "^",
        BinaryOperator::PGBitwiseShiftLeft => "<<",
        BinaryOperator::PGBitwiseShiftRight => ">>",
        BinaryOperator::StringConcat => "||",
        BinaryOperator::PGRegexMatch => "~",
        BinaryOperator::PGRegexIMatch => "~*",
        BinaryOperator::PGRegexNotMatch => "!~",
        BinaryOperator::PGRegexNotIMatch => "!~*",
    }
}

fn datetime_field_str(field: DateTimeField) -> &'static str {
    match field {
        DateTimeField::Year => "YEAR",
        DateTimeField::Month => "MONTH",
        DateTimeField::Day => "DAY",
        DateTimeField::Week => "WEEK",
        DateTimeField::IsoWeek => "ISOWEEK",
        DateTimeField::Hour => "HOUR",
        DateTimeField::Minute => "MINUTE",
        DateTimeField::Second => "SECOND",
        DateTimeField::Quarter => "QUARTER",
        DateTimeField::Dow => "DOW",
        DateTimeField::Doy => "DOY",
        DateTimeField::Isodow => "ISODOW",
        DateTimeField::Epoch => "EPOCH",
        DateTimeField::Millisecond => "MILLISECOND",
        DateTimeField::Microsecond => "MICROSECOND",
    }
}
