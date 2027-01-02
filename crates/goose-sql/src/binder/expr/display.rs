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

//! Thin alias formatting helpers delegating canonical SQL AST formatting to
//! `fmt::Display` on `goose_parser::ast::{Expr, Function}`.

use stacksafe::stacksafe;

use crate::syntax::ast::BinaryOperator;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::Function;
use crate::syntax::ast::InTarget;
use crate::syntax::ast::Value;

/// Formats a raw SQL expression for use as an unaliased output column name.
/// Returns `None` when the caller should fall back to the bound IR `output_name()`.
pub(crate) fn format_unnamed_expr(expr: &SqlExpr) -> Option<String> {
    if let ExprKind::Value(val) = &expr.kind {
        return match &val.value {
            Value::Placeholder(token) => Some(token.clone()),
            _ => None,
        };
    }
    if !is_alias_displayable(expr) {
        return None;
    }
    Some(expr.to_string())
}

pub(crate) fn format_window_function(func: &Function) -> String {
    if func
        .try_for_each_child(|child| {
            if is_alias_displayable(child) {
                Ok(())
            } else {
                Err(())
            }
        })
        .is_ok()
    {
        func.to_string()
    } else {
        func.name.to_string()
    }
}

#[stacksafe]
fn is_alias_displayable(expr: &SqlExpr) -> bool {
    match &expr.kind {
        ExprKind::Subquery(_)
        | ExprKind::Exists { .. }
        | ExprKind::GroupingSets(_)
        | ExprKind::Cube(_)
        | ExprKind::Rollup(_) => return false,
        ExprKind::In { target, .. } => match target {
            InTarget::Subquery(_) | InTarget::Quantified(..) => return false,
            InTarget::QuantifiedArray(op, _)
                if !matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                ) =>
            {
                return false;
            }
            InTarget::List(_) | InTarget::QuantifiedArray(..) => {}
        },
        _ => {}
    }
    expr.try_for_each_child(|child| {
        if is_alias_displayable(child) {
            Ok(())
        } else {
            Err(())
        }
    })
    .is_ok()
}
