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

//! Reduce outer joins only when a dominating condition cannot pass a null-extended row.
use goose_ir::BinaryOp;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::UnaryOp;

use crate::support::bindings::column_at;
use crate::support::bindings::map_columns;
use crate::support::bindings::peel_column_projects;
use crate::support::bindings::schemas_disjoint_bound_ids;
use crate::support::bindings::slot;
use crate::support::bindings::split_join_condition_infallible;
use crate::support::bindings::total;

#[stacksafe::stacksafe]
pub fn strict(e: &Expr, s: &dyn Fn(&Expr) -> bool) -> bool {
    match e {
        Expr::Column { .. } => s(e),
        Expr::InList { expr, list, .. } => !list.is_empty() && strict(expr, s),
        // A NULL bound can be masked by FALSE on the other comparison.
        Expr::Between { expr, .. } => strict(expr, s),
        Expr::ScalarFunction { func, args, .. } => match func {
            ScalarFunc::Coalesce => args
                .iter()
                .all(|arg| matches!(arg, Expr::Literal(v) if v.is_null()) || strict(arg, s)),
            // The binary || operator binds to ConcatStrict. CONCAT skips NULLs.
            ScalarFunc::ConcatStrict
            | ScalarFunc::Like
            | ScalarFunc::Lower
            | ScalarFunc::Upper
            | ScalarFunc::Trim
            | ScalarFunc::Ltrim
            | ScalarFunc::Rtrim
            | ScalarFunc::Substring
            | ScalarFunc::StartsWith
            | ScalarFunc::EndsWith
            | ScalarFunc::Contains
            | ScalarFunc::Length
            | ScalarFunc::Replace
            | ScalarFunc::Translate
            | ScalarFunc::SplitPart
            | ScalarFunc::RegexpMatches
            | ScalarFunc::RegexpExtract
            | ScalarFunc::DateTrunc
            | ScalarFunc::DatePart
            | ScalarFunc::ExtractYear
            | ScalarFunc::ExtractMonth
            | ScalarFunc::ExtractDay
            | ScalarFunc::ExtractEpoch
            | ScalarFunc::Abs
            | ScalarFunc::Ceil
            | ScalarFunc::Floor
            | ScalarFunc::Round
            | ScalarFunc::Sqrt
            | ScalarFunc::Ln
            | ScalarFunc::Log10
            | ScalarFunc::Exp
            | ScalarFunc::Power
            | ScalarFunc::JsonExtractScalar
            | ScalarFunc::JsonExtract => args.iter().any(|arg| strict(arg, s)),
            _ => false,
        },
        Expr::TryCast { expr, .. } | Expr::Cast { expr, .. } | Expr::UnaryExpr { expr, .. } => {
            strict(expr, s)
        }
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_arithmetic() || op.is_comparison() => strict(left, s) || strict(right, s),
        Expr::Case {
            when_then,
            else_expr,
            ..
        } => {
            let mut references_side = false;
            for result in when_then
                .iter()
                .map(|(_, then)| then)
                .chain(else_expr.as_deref())
            {
                if matches!(result, Expr::Literal(v) if v.is_null()) {
                    continue;
                }
                if !strict(result, s) {
                    return false;
                }
                references_side = true;
            }
            references_side
        }
        _ => false,
    }
}
#[stacksafe::stacksafe]
pub fn rejects(e: &Expr, s: &dyn Fn(&Expr) -> bool) -> bool {
    match e {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => rejects(left, s) || rejects(right, s),
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Or,
            right,
            ..
        } => rejects(left, s) && rejects(right, s),
        Expr::Literal(ScalarValue::Boolean(false) | ScalarValue::Null(_)) => true,
        Expr::InList {
            expr,
            list,
            negated: false,
        } if list.is_empty() => strict(expr, s),
        Expr::IsNotNull(e) => strict(e, s),
        Expr::UnaryExpr {
            op: UnaryOp::Not,
            expr,
            ..
        } => match expr.as_ref() {
            Expr::IsNull(inner) => strict(inner, s),
            _ => strict(expr, s),
        },
        Expr::Case {
            operand: None,
            when_then,
            else_expr,
            ..
        } => {
            when_then
                .iter()
                .all(|(when, then)| rejects(when, s) || rejects(then, s))
                && else_expr.as_deref().is_none_or(|e| rejects(e, s))
        }
        _ => strict(e, s),
    }
}

/// Resolve output slots positionally. An alias can change every ID and name,
/// while a column projection can also reorder, duplicate or omit slots.
pub fn projected_join(plan: &LogicalPlan) -> Option<(&LogicalPlan, Vec<usize>)> {
    if !matches!(
        plan,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(_),
            ..
        } | LogicalPlan::Project { .. }
    ) {
        return None;
    }
    let (base, slots) = peel_column_projects(plan)?;
    matches!(
        base,
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(_),
            ..
        }
    )
    .then_some((base, slots))
}

// Removing a padded row skips evaluation of the whole predicate, including
// CASE conditions and siblings of the expression proving null rejection.
fn safe_on_padding(expr: &Expr, schema: &Schema, side: &dyn Fn(&Expr) -> bool) -> bool {
    if total(expr, schema) {
        return true;
    }
    // These string kernels are fallible on real values, but produce NULL
    // without processing text on a NULL input. Check eager arguments too.
    let padded = goose_ir::transform_expr_up_infallible(expr.clone(), &mut |node| {
        if let Expr::ScalarFunction {
            func,
            args,
            data_type,
        } = &node
            && matches!(
                (func, args.as_slice()),
                (ScalarFunc::Lower | ScalarFunc::Upper, [_])
                    | (ScalarFunc::ConcatStrict | ScalarFunc::Like, [_, _])
            )
            && (strict(&args[0], side)
                || (*func == ScalarFunc::ConcatStrict && strict(&args[1], side)))
            && args.iter().all(|arg| total(arg, schema))
        {
            return Transformed::yes(Expr::Literal(ScalarValue::Null(data_type.clone())));
        }
        Transformed::no(node)
    });
    padded.transformed && total(&padded.data, schema)
}

fn strengthen<'a>(
    mut plan: &mut LogicalPlan,
    keys: impl Iterator<Item = &'a Expr> + Clone,
    predicate: Option<(&Expr, &Schema, usize)>,
) -> bool {
    let Some((
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(join_type),
            schema,
            ..
        },
        slots,
    )) = projected_join(plan)
    else {
        return false;
    };
    if !matches!(join_type, JoinType::Left | JoinType::Right | JoinType::Full) {
        return false;
    }
    let (ls, rs) = (left.schema_ref(), right.schema_ref());
    if schema.len() != ls.len() + rs.len() || !schemas_disjoint_bound_ids(&ls, &rs) {
        return false;
    }
    // Resolve against the entire evaluation schema before testing membership.
    // Looking up an unbound name on one side alone could capture the wrong column.
    let output = plan.schema_ref();
    let condition = |right: bool| {
        let belongs = |i: usize| slots.get(i).is_some_and(|&i| (i >= ls.len()) == right);
        let key_side = |e: &Expr| slot(e, &output).is_some_and(belongs);
        if !keys
            .clone()
            .all(|key| safe_on_padding(key, &output, &key_side))
        {
            return false;
        }
        // A strict hash key precludes a match before the residual is evaluated.
        keys.clone().any(|key| strict(key, &key_side))
            || predicate.is_some_and(|(pred, input, offset)| {
                let side = |e: &Expr| {
                    slot(e, input)
                        .and_then(|i| i.checked_sub(offset))
                        .is_some_and(belongs)
                };
                rejects(pred, &side) && safe_on_padding(pred, input, &side)
            })
    };
    let l = *join_type != JoinType::Left && condition(false);
    let r = *join_type != JoinType::Right && condition(true);
    let next = match (*join_type, l, r) {
        (JoinType::Left, _, true) | (JoinType::Right, true, _) | (JoinType::Full, true, true) => {
            JoinType::Inner
        }
        (JoinType::Full, true, false) => JoinType::Left,
        (JoinType::Full, false, true) => JoinType::Right,
        _ => return false,
    };
    while let LogicalPlan::Project { input, .. } = plan {
        plan = input;
    }
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(join_type),
        ..
    } = plan
    else {
        unreachable!()
    };
    *join_type = next;
    true
}

pub fn rewrite(mut p: LogicalPlan) -> Transformed<LogicalPlan> {
    if let Some(plan) = inner_below_left(&p) {
        return Transformed::yes(plan);
    }
    let changed = match &mut p {
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema();
            strengthen(input, std::iter::empty(), Some((predicate, &schema, 0)))
        }
        LogicalPlan::Join {
            left,
            right,
            condition,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            schema,
        } => {
            let (ls, rs) = (left.schema_ref(), right.schema_ref());
            let (on, filter) = split_join_condition_infallible(condition.as_ref(), &ls, &rs);
            let offset = ls.len();
            drop((ls, rs));
            let l = strengthen(
                left,
                on.iter().map(|(e, _)| e),
                filter.as_ref().map(|e| (e, &*schema, 0)),
            );
            let r = strengthen(
                right,
                on.iter().map(|(_, e)| e),
                filter.as_ref().map(|e| (e, &*schema, offset)),
            );
            l || r
        }
        _ => false,
    };
    Transformed {
        data: p,
        transformed: changed,
    }
}

struct ProjectedLeft<'a> {
    a: &'a LogicalPlan,
    b: &'a LogicalPlan,
    condition: Option<&'a Expr>,
    ab: &'a Schema,
    slot_map: Vec<usize>,
}

fn unwrap_projected_left(plan: &LogicalPlan) -> Option<ProjectedLeft<'_>> {
    let (plan, slot_map) = projected_join(plan)?;
    let LogicalPlan::Join {
        left: a,
        right: b,
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: outer_condition,
        schema: ab,
    } = plan
    else {
        return None;
    };
    Some(ProjectedLeft {
        a,
        b,
        condition: outer_condition.as_ref(),
        ab,
        slot_map,
    })
}

// Rebind references to the original slot's exact field name before changing
// either input. This also prevents a qualifier fallback from capturing a new field.
pub fn inner_below_left(plan: &LogicalPlan) -> Option<LogicalPlan> {
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition,
        schema,
    } = plan
    else {
        return None;
    };
    let (on, _) = split_join_condition_infallible(
        condition.as_ref(),
        &left.schema_ref(),
        &right.schema_ref(),
    );
    if on.is_empty() {
        return None;
    }
    push_inner_below_left_side(left, right, true, condition.as_ref(), schema)
        .or_else(|| push_inner_below_left_side(right, left, false, condition.as_ref(), schema))
}

fn push_inner_below_left_side(
    outer_side: &LogicalPlan,
    c: &LogicalPlan,
    left_is_outer: bool,
    condition: Option<&Expr>,
    schema: &Schema,
) -> Option<LogicalPlan> {
    let ProjectedLeft {
        a,
        b,
        condition: outer_condition,
        ab,
        slot_map,
    } = unwrap_projected_left(outer_side)?;
    let proj_schema = outer_side.schema_ref();
    let (sa, sb, sc) = (a.schema_ref(), b.schema_ref(), c.schema_ref());
    let expected_schema = if left_is_outer {
        proj_schema.merge(&sc)
    } else {
        sc.merge(&proj_schema)
    };
    let ac = sa.merge(&sc);
    let b_out = Schema::new(ab.fields.get(sa.len()..)?.to_vec());
    let acb = ac.merge(&b_out);
    if expected_schema != *schema
        || ab.len() != sa.len() + sb.len()
        || ab.fields[..sa.len()] != sa.fields
        || ab.fields[sa.len()..]
            .iter()
            .zip(&sb.fields)
            .any(|(out, input)| {
                out.column_id() != input.column_id() || out.data_type != input.data_type
            })
        || acb
            .fields
            .iter()
            .map(goose_ir::Field::column_id)
            .collect::<std::collections::HashSet<_>>()
            .len()
            != acb.len()
    {
        return None;
    }

    // Recheck each emitted reference in its new scope. ID-less references
    // can become ambiguous after C moves alongside A.
    let bind = |e: &Expr, from: &Schema, to: &Schema, remap: &dyn Fn(usize) -> Option<usize>| {
        if !total(e, from) {
            return None;
        }
        map_columns(e, |v| column_at(to, remap(slot(v, from)?)?))
    };
    let preserved = |i: usize| (slot_map[i] < sa.len()).then_some(slot_map[i]);
    let inner_condition = match condition {
        Some(e) => Some(bind(e, schema, &ac, &|i| {
            if left_is_outer {
                if i < proj_schema.len() {
                    preserved(i)
                } else {
                    Some(sa.len() + i - proj_schema.len())
                }
            } else if i < sc.len() {
                Some(sa.len() + i)
            } else {
                preserved(i - sc.len())
            }
        })?),
        None => None,
    };
    let shifted = |i: usize| if i < sa.len() { i } else { i + sc.len() };
    let left_condition = match outer_condition {
        Some(e) => Some(bind(e, &sa.merge(&sb), &acb, &|i| Some(shifted(i)))?),
        None => None,
    };
    let projected = slot_map.iter().map(|&i| column_at(&acb, shifted(i)));
    let other = (0..sc.len()).map(|i| column_at(&acb, sa.len() + i));
    let exprs = if left_is_outer {
        projected.chain(other).collect::<Option<_>>()?
    } else {
        other.chain(projected).collect::<Option<_>>()?
    };
    let inner = LogicalPlan::Join {
        left: Box::new(a.clone()),
        right: Box::new(c.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: inner_condition,
        schema: ac,
    };
    let outer = LogicalPlan::Join {
        left: Box::new(inner),
        right: Box::new(b.clone()),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: left_condition,
        schema: acb,
    };
    Some(LogicalPlan::Project {
        input: Box::new(outer),
        exprs,
        schema: schema.clone(),
    })
}
