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

//! Propagate literal comparisons, ranges and membership tests within an inner-join region.
pub(crate) mod classes;
pub(crate) mod constants;
pub(crate) mod propagate;

use classes::literal;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::Transformed;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::widen_domain;

use crate::BuiltinRuleId;
use crate::OptimizerRule;
use crate::algebra::CteBlockAnalysis;
use crate::algebra::Scope;
use crate::rules::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
use crate::rules::predicate_pushdown::normalize_predicate;
use crate::rules::predicate_pushdown::predicate_bytes;
use crate::support::bindings::column_id;
use crate::support::bindings::map_columns;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::slot;

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_UNION_BRANCH_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_KNOWN_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_KEY_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_DIRECT_CONST_INTERVALS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }
}
#[cfg(feature = "test-utils")]
use test_counters::TEST_KNOWN_INTERVALS;

pub struct EquivalencePropagation;

// Keep narrow gaps for propagation without growing a list of disjoint
// intervals for each exclusion. Exact point exclusions are tracked separately.
pub(crate) const MAX_PROP_DOMAIN_RANGES: usize = 16;

pub(crate) fn compact(d: ProvenDomain) -> ProvenDomain {
    widen_domain(d, MAX_PROP_DOMAIN_RANGES)
}

pub(crate) fn tighten_known(old: &mut ProvenDomain, d: &ProvenDomain) {
    #[cfg(feature = "test-utils")]
    TEST_KNOWN_INTERVALS.with(|c| c.set(c.get() + old.ranges().len() + d.ranges().len()));
    *old = compact(old.intersect(d));
}

pub(crate) fn resolved_slot(e: &Expr, schema: &Schema) -> Option<usize> {
    let i = slot(e, schema)?;
    let f = schema.fields.get(i)?;
    resolved_col_ref(schema, i)?;
    let fid = f.column_id();
    (fid.is_bound() && Some(fid) == column_id(e)).then_some(i)
}

pub(crate) fn bound(e: &Expr, s: &goose_ir::Schema) -> Option<Expr> {
    map_columns(e, |c| resolved_col_ref(s, resolved_slot(c, s)?))
}

pub(crate) fn resolved_slot_in(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<usize> {
    let i = index.unique_slot(e)?;
    let f = index.schema().fields.get(i)?;
    index.resolved_col_ref(i)?;
    let fid = f.column_id();
    (fid.is_bound() && Some(fid) == column_id(e)).then_some(i)
}

pub(crate) fn child_slot_in_root_indexed(
    child_schema: &Schema,
    i: usize,
    root_index: &SchemaSlotIndex<'_>,
) -> Option<(usize, Expr)> {
    let field = child_schema.fields.get(i)?;
    let fid = field.column_id();
    if !fid.is_bound() {
        return None;
    }
    let col = goose_ir::col_ref(field);
    let output = root_index.unique_slot(&col)?;
    let rf = root_index.schema().fields.get(output)?;
    if rf.column_id() != fid {
        return None;
    }
    let resolved = root_index.resolved_col_ref(output)?;
    Some((output, resolved))
}

pub(crate) fn bound_in_root_from_schema(
    e: &Expr,
    child_schema: &Schema,
    root_index: &SchemaSlotIndex<'_>,
) -> Option<Expr> {
    map_columns(e, |c| {
        let id = column_id(c)?;
        if !id.is_bound() {
            return None;
        }
        let mut found = None;
        for (idx, f) in child_schema.fields.iter().enumerate() {
            if f.column_id() == id {
                if found.is_some() {
                    return None;
                }
                found = Some(idx);
            }
        }
        let i = found?;
        Some(child_slot_in_root_indexed(child_schema, i, root_index)?.1)
    })
}

pub(crate) fn bound_in_root_indexed(
    e: &Expr,
    child_index: &SchemaSlotIndex<'_>,
    root_index: &SchemaSlotIndex<'_>,
) -> Option<Expr> {
    let child_schema = child_index.schema();
    map_columns(e, |c| {
        let i = resolved_slot_in(c, child_index)?;
        Some(child_slot_in_root_indexed(child_schema, i, root_index)?.1)
    })
}

pub(crate) fn constrained_column_by(
    e: &Expr,
    key: impl Fn(&Expr) -> Option<usize>,
) -> Option<usize> {
    match e {
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() && literal(right) => key(left),
        Expr::BinaryExpr {
            left, op, right, ..
        } if op.is_comparison() && literal(left) => key(right),
        Expr::Between {
            expr, low, high, ..
        } if literal(low) && literal(high) => key(expr),
        Expr::InList { expr, list, .. } if list.iter().all(literal) => key(expr),
        Expr::IsNotNull(e) => key(e),
        _ => None,
    }
}

pub(crate) fn constrained_column_in(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<usize> {
    constrained_column_by(e, |col| resolved_slot_in(col, index))
}

#[cfg(feature = "test-utils")]
pub(crate) use constants::derive_direct_consts;
use propagate::PropagateCtx;
use propagate::PropagateFlags;

pub(crate) fn constrained_column(e: &Expr, schema: &Schema) -> Option<usize> {
    constrained_column_by(e, |col| resolved_slot(col, schema))
}

pub(crate) fn domain_to_predicates(schema: &Schema, i: usize, domain: &ProvenDomain) -> Vec<Expr> {
    let Some(col) = resolved_col_ref(schema, i) else {
        return vec![];
    };
    domain_bounds(col, domain)
}

pub(crate) fn domain_bounds(col: Expr, domain: &ProvenDomain) -> Vec<Expr> {
    let dt = &col.get_type();
    if !is_substitutable_eq_type(dt)
        || domain.data_type() != dt
        || domain.may_be_null()
        || domain.is_empty()
    {
        return vec![];
    }
    if let Some(v) = domain.singleton_literal() {
        return vec![col.eq(lit(v))];
    }
    let ranges = domain.ranges();
    if ranges.len() <= 8 && ranges.iter().all(|r| r.exact_point().is_some()) {
        return vec![Expr::InList {
            expr: Box::new(col),
            list: ranges
                .iter()
                .filter_map(|r| r.exact_point().cloned().map(lit))
                .collect(),
            negated: false,
        }];
    }
    let mut out = vec![];
    let all = ProvenDomain::all(dt.clone());
    if let (Some(first), Some(last), Some(full)) =
        (ranges.first(), ranges.last(), all.ranges().first())
    {
        if first.start() != full.start()
            && let DomainCut::Before(v) = first.start()
        {
            out.push(col.clone().gte(lit(v.clone())));
        }
        if last.end() != full.end() {
            match last.end() {
                DomainCut::After(v) => out.push(col.clone().lte(lit(v.clone()))),
                DomainCut::Before(v) => out.push(col.clone().lt(lit(v.clone()))),
                _ => {}
            }
        }
    }
    if out.is_empty() {
        out.push(goose_ir::is_not_null(col));
    }
    out
}

/// Whether every row of `plan` already satisfies `pred`.
pub(crate) fn enforced(plan: &LogicalPlan, pred: &Expr, scope: &mut Scope) -> Enforced {
    // Literal rows can satisfy a filter by chance. Pushdown still narrows them.
    let mut pending = vec![plan];
    let mut literal_rows = false;
    while let Some(p) = pending.pop() {
        literal_rows |= matches!(p, LogicalPlan::Values { rows, .. } if !rows.is_empty());
        pending.extend(p.children());
    }
    let opaque = literal_rows.then(|| {
        goose_ir::transform_plan_up_infallible(plan.clone(), &mut |p| match &p {
            LogicalPlan::Values { schema, rows } if !rows.is_empty() => Transformed::yes(
                LogicalPlan::TableScan(TableScanSpec::new("", schema.clone())),
            ),
            _ => Transformed::no(p),
        })
        .data
    });
    let props = LogicalProperties::in_scope_mut(opaque.as_ref().unwrap_or(plan), scope);
    let schema = plan.schema_ref();
    if implied(&props, pred, &schema) {
        return Enforced::Yes;
    }
    // Pushdown substitutes constants for the columns that carry them.
    let mut bytes = predicate_bytes(pred);
    pred.any_expr(&mut |e| {
        if let Some(v) = slot(e, &schema).and_then(|i| props.constants.get(&i)) {
            bytes = bytes.saturating_add(predicate_bytes(&lit(v.clone())));
        }
        bytes > MAX_PROJECTED_PREDICATE_BYTES
    });
    if bytes > MAX_PROJECTED_PREDICATE_BYTES {
        Enforced::Exhausted
    } else {
        Enforced::No
    }
}

/// Filters are stored in canonical form, so try that spelling of `pred` as well.
pub(crate) fn implied(props: &LogicalProperties, pred: &Expr, schema: &Schema) -> bool {
    let index = SchemaSlotIndex::new(schema);
    props.implies(pred, &index)
        || crate::rules::canonicalize::canonicalize_expr_with_index(
            pred.clone(),
            schema,
            &index,
            None,
        )
        .is_ok_and(|c| c.transformed && props.implies(&c.data, &index))
        || props.expand(pred, &index).is_some_and(|(e, inputs)| {
            // Factoring can expose terms enforced on different inputs.
            normalize_predicate(e, &inputs).is_ok_and(|e| props.implies_expanded(&e.data, &inputs))
        })
}

pub(crate) mod types {
    use std::collections::HashMap;

    use goose_ir::ScalarValue;

    #[derive(Default)]
    pub struct DirectConsts {
        pub(crate) entries: HashMap<isize, ScalarValue>,
        pub(crate) shift: isize,
    }

    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Enforced {
        Yes,
        No,
        /// The predicate is too large to push down, so do not add it either.
        Exhausted,
    }

    impl Enforced {
        pub fn all(checks: impl IntoIterator<Item = Self>) -> Self {
            let mut result = Self::Yes;
            for check in checks {
                match check {
                    Self::No => return Self::No,
                    Self::Exhausted => result = Self::Exhausted,
                    Self::Yes => {}
                }
            }
            result
        }
    }
}
pub(crate) use types::DirectConsts;
pub(crate) use types::Enforced;

impl OptimizerRule for EquivalencePropagation {
    fn name(&self) -> &'static str {
        "EquivalencePropagation"
    }

    fn builtin_id(&self) -> Option<BuiltinRuleId> {
        Some(BuiltinRuleId::EquivalencePropagation)
    }

    fn optimize_with_memo_id(
        &self,
        plan: LogicalPlan,
        root_id: PlanId,
        _stats: Option<&dyn goose_ir::StatisticsProvider>,
        memo: &mut PlanMemo,
    ) -> Result<(LogicalPlan, bool, Option<PlanId>), goose_ir::IrError> {
        let analysis = CteBlockAnalysis::analyze_with_memo(&plan, root_id, memo);
        let mut root_scope = Scope::new();
        let empty_env = CteEnv::empty();
        let mut ctx = PropagateCtx {
            scope: &mut root_scope,
            analysis: &analysis,
            memo,
        };
        let out = ctx.propagate(
            plan,
            PropagateFlags {
                in_region: false,
                allow_ineq: true,
                need_props: false,
            },
            Some(root_id),
            ScopeId::EMPTY,
            &empty_env,
        )?;
        let out_id = (!out.plan.transformed).then_some(root_id);
        Ok((out.plan.data, out.plan.transformed, out_id))
    }
}
