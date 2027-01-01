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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;

use crate::binder::SqlBinder;
use crate::binder::expr::SelectAliases;
use crate::binder::scope::BindScope;
use crate::error::SqlError;
use crate::syntax::ast::BinaryOperator;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::InTarget;

impl SqlBinder<'_> {
    pub(crate) fn lower_like(
        &self,
        expr: &SqlExpr,
        pattern: &SqlExpr,
        escape_char: Option<&SqlExpr>,
        (negated, case_insensitive): (bool, bool),
        (scope, aliases): (&BindScope, &SelectAliases),
    ) -> exn::Result<UntypedExpr, SqlError> {
        let mut value = self.lower_expr(expr, scope, aliases)?;
        let mut pattern = self.lower_expr(pattern, scope, aliases)?;
        let mut escape = escape_char
            .map(|esc| self.lower_expr(esc, scope, aliases))
            .transpose()?;
        if case_insensitive {
            // Without a literal sigma, wildcards treat both forms alike. Keep
            // LIKE(LOWER(column), ...) recognizable for scan pushdown.
            let normalize_sigma = match &pattern {
                UntypedExpr::Literal(ScalarValue::Utf8(s))
                | UntypedExpr::Typed(Expr::Literal(ScalarValue::Utf8(s))) => {
                    s.contains(['Σ', 'σ', 'ς'])
                }
                _ => true,
            };
            if let Some(esc) = escape.take() {
                let (quoted, token) = ilike_pattern(pattern, esc);
                pattern = quoted;
                escape = Some(token);
            }
            value = ilike_fold(value, normalize_sigma);
            pattern = ilike_fold(pattern, normalize_sigma);
        }
        let mut args = vec![value, pattern];
        args.extend(escape);
        Ok(maybe_negate(
            UntypedExpr::ScalarFunction {
                func: ScalarFunc::Like,
                args,
            },
            negated,
        ))
    }

    pub(crate) fn lower_in(
        &self,
        inner: &SqlExpr,
        target: &InTarget,
        negated: bool,
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        if let InTarget::Subquery(q) | InTarget::Quantified(_, q) = target {
            // ALL is the negation of ANY with the complementary comparison.
            let comparison = match target {
                InTarget::Quantified(op, _) => match (op, negated) {
                    (BinaryOperator::Eq, false) | (BinaryOperator::NotEq, true) => BinaryOp::Eq,
                    (BinaryOperator::NotEq, false) | (BinaryOperator::Eq, true) => BinaryOp::NotEq,
                    (BinaryOperator::Lt, false) | (BinaryOperator::GtEq, true) => BinaryOp::Lt,
                    (BinaryOperator::LtEq, false) | (BinaryOperator::Gt, true) => BinaryOp::LtEq,
                    (BinaryOperator::Gt, false) | (BinaryOperator::LtEq, true) => BinaryOp::Gt,
                    (BinaryOperator::GtEq, false) | (BinaryOperator::Lt, true) => BinaryOp::GtEq,
                    _ => exn::bail!(SqlError::invalid_sql("Invalid quantified comparison")),
                },
                _ => BinaryOp::Eq,
            };
            return Ok(UntypedExpr::InSubquery {
                comparison,
                expr: Box::new(self.lower_expr(inner, scope, aliases)?),
                subquery: self.bind_expression_query(q, scope, true)?,
                negated,
            });
        }
        if let InTarget::QuantifiedArray(op, array_expr) = target {
            let op_str = match op {
                BinaryOperator::Eq => "=",
                BinaryOperator::NotEq => "<>",
                BinaryOperator::Lt => "<",
                BinaryOperator::LtEq => "<=",
                BinaryOperator::Gt => ">",
                BinaryOperator::GtEq => ">=",
                _ => exn::bail!(SqlError::invalid_sql("Invalid quantified comparison")),
            };
            let lhs = self.lower_expr(inner, scope, aliases)?;
            let arr = self.lower_expr(array_expr, scope, aliases)?;
            return Ok(UntypedExpr::ScalarFunction {
                func: ScalarFunc::QuantifiedArray,
                args: vec![
                    lhs,
                    arr,
                    UntypedExpr::Literal(ScalarValue::Utf8(op_str.to_owned())),
                    UntypedExpr::Literal(ScalarValue::Utf8(
                        if negated { "ALL" } else { "ANY" }.to_owned(),
                    )),
                ],
            });
        }
        let InTarget::List(items) = target else {
            exn::bail!(SqlError::invalid_sql(
                "Only IN (list) is currently supported"
            ));
        };
        if let ExprKind::Tuple(keys) = &inner.kind {
            let keys = keys
                .iter()
                .map(|k| self.lower_type_operand(k, scope, aliases))
                .collect::<Result<Vec<_>, _>>()?;
            let mut rows = Vec::with_capacity(items.len());
            for item in items {
                let ExprKind::Tuple(row) = &item.kind else {
                    exn::bail!(SqlError::invalid_sql("Expected a row in tuple IN"));
                };
                if row.len() != keys.len() || row.is_empty() {
                    exn::bail!(SqlError::invalid_sql("Tuple IN arity mismatch"));
                }
                let lowered_row = row
                    .iter()
                    .map(|v| self.lower_type_operand(v, scope, aliases))
                    .collect::<Result<Vec<_>, _>>()?;
                rows.push(lowered_row);
            }
            if rows.is_empty() {
                return Ok(maybe_negate(
                    UntypedExpr::Literal(ScalarValue::Boolean(false)),
                    negated,
                ));
            }
            if let [single_key] = keys.as_slice() {
                let list = rows
                    .into_iter()
                    .map(|mut r| r.pop().expect("arity 1 verified above"))
                    .collect();
                return Ok(UntypedExpr::InList {
                    expr: Box::new(single_key.clone()),
                    list,
                    negated,
                });
            }
            if rows.len() > 1 && keys.iter().any(untyped_is_volatile) {
                let schema = self.schema_with_specials(&scope.schema());
                let result = lower_volatile_tuple_in(keys, rows, &schema)?;
                return Ok(maybe_negate(result, negated));
            }
            let mut disjunction: Option<UntypedExpr> = None;
            for row in rows {
                let conjunction = keys
                    .iter()
                    .zip(row)
                    .map(|(k, v)| UntypedExpr::BinaryExpr {
                        left: Box::new(k.clone()),
                        op: BinaryOp::Eq,
                        right: Box::new(v),
                    })
                    .reduce(|a, b| UntypedExpr::BinaryExpr {
                        left: Box::new(a),
                        op: BinaryOp::And,
                        right: Box::new(b),
                    })
                    .expect("non-empty row verified above");
                disjunction = Some(match disjunction {
                    Some(prev) => UntypedExpr::BinaryExpr {
                        left: Box::new(prev),
                        op: BinaryOp::Or,
                        right: Box::new(conjunction),
                    },
                    None => conjunction,
                });
            }
            let result = disjunction.unwrap_or(UntypedExpr::Literal(ScalarValue::Boolean(false)));
            return Ok(maybe_negate(result, negated));
        }
        let mut list = Vec::with_capacity(items.len());
        for item in items {
            list.push(self.lower_type_operand(item, scope, aliases)?);
        }
        let lhs = self.lower_type_operand(inner, scope, aliases)?;
        Ok(UntypedExpr::InList {
            expr: Box::new(lhs),
            list,
            negated,
        })
    }
}

fn text(value: &str) -> UntypedExpr {
    UntypedExpr::Literal(ScalarValue::Utf8(value.into()))
}

// Wildcards count characters after LOWER, including any expansions. Normalize
// final sigma because the pattern and input can have different word boundaries.
fn ilike_fold(value: UntypedExpr, normalize_sigma: bool) -> UntypedExpr {
    let lower = UntypedExpr::ScalarFunction {
        func: ScalarFunc::Lower,
        args: vec![value],
    };
    if !normalize_sigma {
        return lower;
    }
    UntypedExpr::ScalarFunction {
        func: ScalarFunc::Replace,
        args: vec![lower, text("ς"), text("σ")],
    }
}

// Re-quote escape pairs before folding so an ordinary letter cannot turn
// into an escape. A trailing escape stays unpaired for LIKE to diagnose.
fn ilike_pattern(pattern: UntypedExpr, escape: UntypedExpr) -> (UntypedExpr, UntypedExpr) {
    if let UntypedExpr::Literal(ScalarValue::Utf8(token))
    | UntypedExpr::Typed(Expr::Literal(ScalarValue::Utf8(token))) = &escape
        && token.chars().all(|c| !c.is_alphabetic())
    {
        return (pattern, escape);
    }
    let rewrite = |input, regex, replacement| UntypedExpr::ScalarFunction {
        func: ScalarFunc::RegexpReplace,
        args: vec![input, regex, text(replacement), text("g")],
    };
    // Quote the user-supplied character in the matcher. With an empty
    // escape only literal backslashes need quoting.
    let quoted = rewrite(escape.clone(), text(r"([\\.^$|?*+(){}\[\]])"), r"\\$1");
    let pairs = rewrite(quoted, text("(?s)^(.+)$"), "(?s)$1(.?)|");
    let matcher = UntypedExpr::ScalarFunction {
        func: ScalarFunc::ConcatStrict,
        args: vec![pairs, text(r"(\\)")],
    };
    let pattern = rewrite(pattern, matcher, r"\\$1$2");
    // Preserve invalid multi-character tokens for LIKE's length check.
    let token = rewrite(escape, text("(?s)^.?$"), r"\\");
    (pattern, token)
}

fn untyped_is_volatile(expr: &UntypedExpr) -> bool {
    expr.any_expr(&mut |node| match node {
        UntypedExpr::ScalarFunction { func, .. } => {
            func.volatility() == goose_ir::Volatility::Volatile
        }
        UntypedExpr::ScalarSubquery(plan)
        | UntypedExpr::Exists { subquery: plan, .. }
        | UntypedExpr::InSubquery { subquery: plan, .. } => {
            plan.volatility() == goose_ir::Volatility::Volatile
        }
        UntypedExpr::Typed(typed) => {
            typed.intrinsic_properties().volatility == goose_ir::Volatility::Volatile
        }
        _ => false,
    })
}

/// Evaluates volatile LHS tuple keys once per row via single-operand `CASE MAKE_ARRAY(k)`
/// dispatch while preserving SQL three-valued equality across all list tuples.
fn lower_volatile_tuple_in(
    keys: Vec<UntypedExpr>,
    rows: Vec<Vec<UntypedExpr>>,
    schema: &Schema,
) -> exn::Result<UntypedExpr, SqlError> {
    let num_rows = rows.len();
    let num_cols = keys.len();
    let mut cols: Vec<Vec<UntypedExpr>> = (0..num_cols)
        .map(|_| Vec::with_capacity(num_rows))
        .collect();
    for row in rows {
        for (c, v) in row.into_iter().enumerate() {
            cols[c].push(v);
        }
    }

    let and_opt = |a: Option<UntypedExpr>, b: UntypedExpr| -> UntypedExpr {
        match a {
            Some(prev) => UntypedExpr::BinaryExpr {
                left: Box::new(prev),
                op: BinaryOp::And,
                right: Box::new(b),
            },
            None => b,
        }
    };
    let disjoin = |terms: Vec<UntypedExpr>| -> UntypedExpr {
        terms
            .into_iter()
            .reduce(|a, b| UntypedExpr::BinaryExpr {
                left: Box::new(a),
                op: BinaryOp::Or,
                right: Box::new(b),
            })
            .unwrap_or(UntypedExpr::Literal(ScalarValue::Boolean(false)))
    };

    let mut residuals: Vec<Option<UntypedExpr>> = vec![None; num_rows];
    let mut volatile_cols: Vec<(UntypedExpr, Vec<UntypedExpr>, DataType)> = Vec::new();
    for (k, col_vals) in keys.into_iter().zip(cols) {
        if !untyped_is_volatile(&k) {
            for (r, v) in residuals.iter_mut().zip(col_vals) {
                let cmp = UntypedExpr::BinaryExpr {
                    left: Box::new(k.clone()),
                    op: BinaryOp::Eq,
                    right: Box::new(v),
                };
                *r = Some(and_opt(r.take(), cmp));
            }
            continue;
        }
        // Validate every pairwise comparison first so diagnostics match standard tuple IN, then
        // coerce the column to a uniform comparison type via `InList`.
        for v in &col_vals {
            let pair = UntypedExpr::BinaryExpr {
                left: Box::new(k.clone()),
                op: BinaryOp::Eq,
                right: Box::new(v.clone()),
            };
            goose_function::type_check(pair, schema).map_err(SqlError::from_function)?;
        }
        let checked = goose_function::type_check(
            UntypedExpr::InList {
                expr: Box::new(k),
                list: col_vals,
                negated: false,
            },
            schema,
        )
        .map_err(SqlError::from_function)?;
        let Expr::InList {
            ref expr, ref list, ..
        } = checked
        else {
            unreachable!("type_check on InList returns Expr::InList")
        };
        let common_ty = expr.get_type();
        let untyped_k = UntypedExpr::from((**expr).clone());
        let untyped_vals = list.iter().cloned().map(UntypedExpr::from).collect();
        volatile_cols.push((untyped_k, untyped_vals, common_ty));
    }

    let base_residuals: Vec<UntypedExpr> = residuals
        .into_iter()
        .map(|r| r.unwrap_or(UntypedExpr::Literal(ScalarValue::Boolean(true))))
        .collect();

    fn build_case(
        vol_cols: &[(UntypedExpr, Vec<UntypedExpr>, DataType)],
        cur_residuals: Vec<UntypedExpr>,
        disjoin: &dyn Fn(Vec<UntypedExpr>) -> UntypedExpr,
    ) -> UntypedExpr {
        let Some(((k, vals, common_ty), rest)) = vol_cols.split_first() else {
            return disjoin(cur_residuals);
        };
        let wrap_arr = |e: UntypedExpr| UntypedExpr::ScalarFunction {
            func: ScalarFunc::MakeArray,
            args: vec![e],
        };
        let typed_null = || UntypedExpr::Literal(ScalarValue::Null(common_ty.clone()));
        let bool_null = || UntypedExpr::Literal(ScalarValue::Null(DataType::Boolean));

        let finish = |next_res: Vec<UntypedExpr>| build_case(rest, next_res, disjoin);

        // Arm 0: `k IS NULL` -> `MAKE_ARRAY(k) = MAKE_ARRAY(NULL)`.
        let null_arm_res: Vec<UntypedExpr> = vals
            .iter()
            .zip(&cur_residuals)
            .map(|(v, r)| UntypedExpr::BinaryExpr {
                left: Box::new(UntypedExpr::BinaryExpr {
                    left: Box::new(typed_null()),
                    op: BinaryOp::Eq,
                    right: Box::new(v.clone()),
                }),
                op: BinaryOp::And,
                right: Box::new(r.clone()),
            })
            .collect();
        let mut when_then = vec![(wrap_arr(typed_null()), finish(null_arm_res))];

        // Arms `1..`: `k` matches non-null `vals[j]`.
        for (j, vj) in vals.iter().enumerate() {
            if matches!(vj, UntypedExpr::Literal(sv) if sv.is_null()) {
                continue;
            }
            let when_val = match vj {
                UntypedExpr::Literal(_) => wrap_arr(vj.clone()),
                other => UntypedExpr::Case {
                    operand: None,
                    when_then: vec![(
                        UntypedExpr::IsNotNull(Box::new(other.clone())),
                        wrap_arr(other.clone()),
                    )],
                    else_expr: Some(Box::new(UntypedExpr::Literal(ScalarValue::Null(
                        DataType::Variant,
                    )))),
                },
            };
            let arm_res: Vec<UntypedExpr> = vals
                .iter()
                .zip(&cur_residuals)
                .enumerate()
                .map(|(m, (vm, rm))| {
                    if m == j {
                        rm.clone()
                    } else {
                        UntypedExpr::BinaryExpr {
                            left: Box::new(UntypedExpr::BinaryExpr {
                                left: Box::new(vj.clone()),
                                op: BinaryOp::Eq,
                                right: Box::new(vm.clone()),
                            }),
                            op: BinaryOp::And,
                            right: Box::new(rm.clone()),
                        }
                    }
                })
                .collect();
            when_then.push((when_val, finish(arm_res)));
        }

        // `ELSE`: `k` is non-null and unequal to every non-null `vals[m]`.
        let else_res: Vec<UntypedExpr> = vals
            .iter()
            .zip(&cur_residuals)
            .map(|(vm, rm)| {
                let eq_outcome = match vm {
                    UntypedExpr::Literal(sv) if sv.is_null() => bool_null(),
                    UntypedExpr::Literal(_) => UntypedExpr::Literal(ScalarValue::Boolean(false)),
                    other => UntypedExpr::Case {
                        operand: None,
                        when_then: vec![(
                            UntypedExpr::IsNull(Box::new(other.clone())),
                            bool_null(),
                        )],
                        else_expr: Some(Box::new(UntypedExpr::Literal(ScalarValue::Boolean(
                            false,
                        )))),
                    },
                };
                UntypedExpr::BinaryExpr {
                    left: Box::new(eq_outcome),
                    op: BinaryOp::And,
                    right: Box::new(rm.clone()),
                }
            })
            .collect();

        UntypedExpr::Case {
            operand: Some(Box::new(wrap_arr(k.clone()))),
            when_then,
            else_expr: Some(Box::new(finish(else_res))),
        }
    }

    Ok(build_case(&volatile_cols, base_residuals, &disjoin))
}

pub(crate) fn maybe_negate(expr: UntypedExpr, negated: bool) -> UntypedExpr {
    if negated {
        UntypedExpr::UnaryExpr {
            op: UnaryOp::Not,
            expr: Box::new(expr),
        }
    } else {
        expr
    }
}
