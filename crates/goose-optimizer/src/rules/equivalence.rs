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
mod classes;
mod constants;
mod enforced;
mod propagate;

use classes::literal;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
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
use crate::support::bindings::column_id;
use crate::support::bindings::map_columns;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::slot;

#[cfg(feature = "test-utils")]
pub(crate) mod test_counters {
    std::thread_local! {
        pub static TEST_WIDEN_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_IMPLIES_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_ENFORCED_VISITS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_ENFORCED_BRANCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_ENFORCED_COPY_BYTES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
        pub static TEST_FILTER_ACC_WORK: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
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

pub(super) fn compact(d: ProvenDomain) -> ProvenDomain {
    widen_domain(d, MAX_PROP_DOMAIN_RANGES)
}

pub(super) fn tighten_known(old: &mut ProvenDomain, d: &ProvenDomain) {
    #[cfg(feature = "test-utils")]
    TEST_KNOWN_INTERVALS.with(|c| c.set(c.get() + old.ranges().len() + d.ranges().len()));
    *old = compact(old.intersect(d));
}

pub(super) fn resolved_slot(e: &Expr, schema: &Schema) -> Option<usize> {
    let i = slot(e, schema)?;
    let f = schema.fields.get(i)?;
    resolved_col_ref(schema, i)?;
    let fid = f.column_id();
    (fid.is_bound() && Some(fid) == column_id(e)).then_some(i)
}

pub(super) fn bound(e: &Expr, s: &goose_ir::Schema) -> Option<Expr> {
    map_columns(e, |c| resolved_col_ref(s, resolved_slot(c, s)?))
}

pub(super) fn resolved_slot_in(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<usize> {
    let i = index.unique_slot(e)?;
    let f = index.schema().fields.get(i)?;
    index.resolved_col_ref(i)?;
    let fid = f.column_id();
    (fid.is_bound() && Some(fid) == column_id(e)).then_some(i)
}

pub(super) fn child_slot_in_root_indexed(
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

pub(super) fn bound_in_root_from_schema(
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

pub(super) fn bound_in_root_indexed(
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

pub(super) fn constrained_column_by(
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

pub(super) fn constrained_column_in(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<usize> {
    constrained_column_by(e, |col| resolved_slot_in(col, index))
}

#[cfg(feature = "test-utils")]
pub(crate) use constants::derive_direct_consts;
use enforced::PropArena;
pub(crate) use enforced::enforced;
use propagate::PropagateCtx;
use propagate::PropagateFlags;
use propagate::rewrite_equivalence_node;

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

impl ScopeLayer {
    pub(super) fn matches_ctes(&self, ctes: &[goose_ir::CteDef]) -> bool {
        if self.def_count != ctes.len() {
            return false;
        }
        let map = self.map.borrow();
        ctes.iter().all(|d| {
            map.get(&d.id).is_some_and(|entries| {
                entries
                    .iter()
                    .rev()
                    .find(|(step, _)| *step < self.limit)
                    .is_some_and(|(_, val)| val.is_some())
            })
        })
    }

    pub fn apply_to(
        &self,
        active: Option<&ScopeLayer>,
        scope: &mut Scope,
        undo: &mut Vec<(u64, Option<LogicalProperties>)>,
    ) {
        let mut chain = Vec::new();
        let mut cur = Some(self);
        while let Some(layer) = cur {
            if active.is_some_and(|a| std::ptr::eq(layer, a)) {
                break;
            }
            chain.push(layer);
            cur = layer.parent.as_deref();
        }
        for layer in chain.into_iter().rev() {
            for (&id, entries) in layer.map.borrow().iter() {
                if let Some((_, val)) = entries.iter().rev().find(|(step, _)| *step < layer.limit) {
                    let prev = match val {
                        Some(props) => scope.insert(id, (**props).clone()),
                        None => scope.remove(&id),
                    };
                    undo.push((id, prev));
                }
            }
        }
    }
}

/// Small-to-large coordinate-frame merge for shifted join-slot collections in O(N log N).
pub(super) fn merge_shifted<T>(
    left: &mut Vec<T>,
    left_shift: &mut isize,
    mut right: Vec<T>,
    right_shift: isize,
    lw: usize,
    adjust: impl Fn(T, isize) -> T,
) {
    if right.is_empty() {
        return;
    }
    let r_shift = right_shift + lw as isize;
    if left.is_empty() {
        *left = right;
        *left_shift = r_shift;
        return;
    }
    if right.len() > left.len() {
        let delta = *left_shift - r_shift;
        right.extend(std::mem::take(left).into_iter().map(|v| adjust(v, delta)));
        *left = right;
        *left_shift = r_shift;
    } else {
        let delta = r_shift - *left_shift;
        left.extend(right.into_iter().map(|v| adjust(v, delta)));
    }
}

pub(crate) mod types {
    use std::borrow::Cow;
    use std::collections::HashMap;
    use std::collections::HashSet;
    use std::rc::Rc;

    use goose_ir::Expr;
    use goose_ir::ScalarValue;
    use goose_ir::domain::ProvenDomain;
    use goose_ir::properties::LogicalProperties;

    use crate::support::bindings::ExprKey;

    pub type ScopeLog = HashMap<u64, Vec<(usize, Option<Rc<LogicalProperties>>)>>;

    #[derive(Default)]
    pub struct ScopeLayer {
        pub parent: Option<Rc<ScopeLayer>>,
        pub map: Rc<std::cell::RefCell<ScopeLog>>,
        pub limit: usize,
        pub def_count: usize,
    }

    #[derive(Default)]
    pub struct DirectConsts {
        pub(super) entries: HashMap<isize, ScalarValue>,
        pub(super) shift: isize,
    }

    /// Only a definite miss justifies adding an optional inferred filter.
    #[derive(Clone, Copy, Debug, Eq, PartialEq)]
    pub enum Enforced {
        Yes,
        No,
        Exhausted,
    }

    pub struct EnforcedState {
        pub visits_remaining: usize,
        pub(super) bytes_remaining: usize,
        pub pred_interner: HashMap<ExprKey<Cow<'static, Expr>>, u32>,
        pub memo: HashMap<(usize, u32), Enforced>,
    }

    #[derive(Clone, Default)]
    pub struct ExactSlotDomain {
        pub(super) base: Option<Rc<ProvenDomain>>,
        // Immutable shared layers avoid copying large parent exclusion sets when
        // individual projected aliases receive their own `c_i <> val_i` filters.
        pub excluded_layers: Vec<Rc<HashSet<ScalarValue>>>,
        pub(super) excludes_null: bool,
        pub(super) excludes_nan: bool,
        pub(super) overflow: bool,
    }

    #[derive(Clone, Default)]
    pub struct ExactDomainMap {
        pub shift: isize,
        pub total_cost: usize,
        pub slots: HashMap<isize, Rc<ExactSlotDomain>>,
    }
}
pub(crate) use types::DirectConsts;
pub(crate) use types::Enforced;
pub(super) use types::EnforcedState;
pub(super) use types::ExactDomainMap;
pub(super) use types::ExactSlotDomain;
pub(super) use types::ScopeLayer;
pub(super) use types::ScopeLog;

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
        let mut arena = PropArena::default();
        let mut root_scope = Scope::new();
        let empty_env = CteEnv::empty();
        let mut rewrite = rewrite_equivalence_node;
        let mut ctx = PropagateCtx {
            scope: &mut root_scope,
            analysis: &analysis,
            arena: &mut arena,
            memo,
            rewrite: &mut rewrite,
        };
        let out = ctx.propagate(
            plan,
            None,
            PropagateFlags {
                defer: false,
                keep_cache: false,
                allow_ineq: true,
                need_region_facts: false,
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
