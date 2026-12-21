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
use std::borrow::Cow;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::combine_conjunction;
use goose_ir::domain::DomainCut;
use goose_ir::domain::ProvenDomain;
use goose_ir::domain::ValueDomain;
use goose_ir::domain::ValueRange;
use goose_ir::lit;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::MAX_DOMAIN_RANGES;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::expression_constant;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::properties::widen_domain;
use goose_ir::split_conjunction;
use goose_ir::transform_expr_up;

use super::bindings::ExprKey;
use super::bindings::column_id;
use super::bindings::map_columns;
use super::bindings::positional_key;
use super::bindings::resolved_col_ref;
use super::bindings::same_physical_expr;
use super::bindings::slot;
use super::offset;
use super::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
use super::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;
use super::predicate_pushdown::branch_column;
use super::predicate_pushdown::normalize_predicate;
use super::predicate_pushdown::predicate_bytes;
use super::predicate_pushdown::substitute_columns;
use crate::OptimizerRule;
use crate::algebra::CteBlockAnalysis;
use crate::algebra::Scope;
use crate::algebra::derive_node_props_with_output_schema;
use crate::algebra::join_exprs_safe;
use crate::algebra::node_is_infallible_with_schemas;
use crate::algebra::plan_is_infallible_in_scope_mut;
use crate::algebra::plan_is_infallible_memo;
use crate::algebra::restore_scope;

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
use test_counters::*;

pub struct EquivalencePropagation;

// Keep narrow gaps for propagation without growing a list of disjoint
// intervals for each exclusion. Exact point exclusions are tracked separately.
pub(crate) const MAX_PROP_DOMAIN_RANGES: usize = 16;

fn compact(d: ProvenDomain) -> ProvenDomain {
    widen_domain(d, MAX_PROP_DOMAIN_RANGES)
}

fn tighten_known(old: &mut ProvenDomain, d: &ProvenDomain) {
    #[cfg(feature = "test-utils")]
    TEST_KNOWN_INTERVALS.with(|c| c.set(c.get() + old.ranges().len() + d.ranges().len()));
    *old = compact(old.intersect(d));
}

fn resolved_slot(e: &Expr, schema: &Schema) -> Option<usize> {
    let i = slot(e, schema)?;
    let f = schema.fields.get(i)?;
    resolved_col_ref(schema, i)?;
    let fid = f.column_id();
    (fid.is_bound() && Some(fid) == column_id(e)).then_some(i)
}

fn bound(e: &Expr, s: &goose_ir::Schema) -> Option<Expr> {
    map_columns(e, |c| resolved_col_ref(s, resolved_slot(c, s)?))
}

fn resolved_slot_in(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<usize> {
    let i = index.unique_slot(e)?;
    let f = index.schema().fields.get(i)?;
    index.resolved_col_ref(i)?;
    let fid = f.column_id();
    (fid.is_bound() && Some(fid) == column_id(e)).then_some(i)
}

fn child_slot_in_root_indexed(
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

fn bound_in_root_from_schema(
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

fn for_each_conjunct_ref(e: &Expr, f: &mut impl FnMut(&Expr) -> bool) -> bool {
    match e {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => for_each_conjunct_ref(left, f) && for_each_conjunct_ref(right, f),
        other => f(other),
    }
}

fn bound_in_root_indexed(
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

fn constrained_column_in(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<usize> {
    let key = |e| resolved_slot_in(e, index);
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

fn predicate_may_have_col_edge(e: &Expr) -> bool {
    match e {
        Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } => predicate_may_have_col_edge(left) || predicate_may_have_col_edge(right),
        Expr::BinaryExpr {
            op: BinaryOp::Or, ..
        } => true,
        Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq,
            right,
            ..
        } => {
            !matches!(left.as_ref(), Expr::Literal(_))
                && !matches!(right.as_ref(), Expr::Literal(_))
        }
        _ => false,
    }
}
fn literal(e: &Expr) -> bool {
    matches!(e, Expr::Literal(_))
}

fn literal_comparison<'a>(e: &'a Expr, dt: &DataType) -> Option<(BinaryOp, &'a Expr)> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = e
    else {
        return None;
    };
    let (op, value) = if literal(right) {
        (*op, right.as_ref())
    } else if literal(left) {
        (op.flip_comparison()?, left.as_ref())
    } else {
        return None;
    };
    (value.get_type() == *dt).then_some((op, value))
}
pub(crate) fn constrained_column(e: &Expr, schema: &Schema) -> Option<usize> {
    let key = |e| resolved_slot(e, schema);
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

pub(crate) fn domain_to_predicates(schema: &Schema, i: usize, domain: &ProvenDomain) -> Vec<Expr> {
    let Some(col) = resolved_col_ref(schema, i) else {
        return vec![];
    };
    domain_bounds(col, domain)
}

pub(super) fn domain_bounds(col: Expr, domain: &ProvenDomain) -> Vec<Expr> {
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

fn restrictions(
    props: &LogicalProperties,
    prop_slot: usize,
    schema: &Schema,
    out_slot: usize,
) -> Vec<Expr> {
    let field = schema.field(out_slot);
    if !is_substitutable_eq_type(&field.data_type) {
        return vec![];
    }
    if let Some(d) = props.domain(prop_slot) {
        let values = if d.may_be_null() {
            // Matching a comparison excludes NULL on either side.
            d.intersect(&ProvenDomain::null_only(field.data_type.clone()).complement())
        } else {
            d.clone()
        };
        let mut out = domain_to_predicates(schema, out_slot, &values);
        out.retain(|p| !matches!(p, Expr::IsNotNull(_)));
        return out;
    }
    if let Some(v) = props.constants.get(&prop_slot)
        && let Some(col) = resolved_col_ref(schema, out_slot)
    {
        return vec![col.eq(lit(v.clone()))];
    }
    vec![]
}

fn transfer_indexed(
    p: &Expr,
    edge: BinaryOp,
    root_index: &SchemaSlotIndex<'_>,
    source: usize,
    dest: usize,
) -> Option<Expr> {
    use BinaryOp::*;
    let schema = root_index.schema();
    let (from, to) = (schema.field(source), schema.field(dest));
    let target = root_index.resolved_col_ref(dest)?;
    if edge == Eq {
        let pred = rename_constraint(p.clone(), &target);
        if from.data_type == to.data_type {
            return Some(pred);
        }
        // Only an explicit widening edge can connect different integer types.
        return goose_ir::transform_expr_up_opt(pred, &mut |e| match e {
            Expr::Literal(ref v) if v.data_type() == from.data_type => Some(Transformed::yes(lit(
                ScalarValue::from_integer(v.as_integer()?, &to.data_type).ok()?,
            ))),
            Expr::Literal(_) => None,
            _ => Some(Transformed::no(e)),
        })
        .map(|r| r.data);
    }
    if let Expr::Between {
        low,
        high,
        negated: false,
        ..
    } = p
    {
        let c = root_index.resolved_col_ref(source)?;
        let endpoint = if matches!(edge, Lt | LtEq) {
            c.lte(*high.clone())
        } else {
            c.gte(*low.clone())
        };
        return transfer_indexed(&endpoint, edge, root_index, source, dest);
    }
    if from.data_type != to.data_type {
        return None;
    }
    transfer_directed_bound(p, edge, &from.data_type, target)
}

fn transfer_directed_bound(p: &Expr, edge: BinaryOp, dt: &DataType, target: Expr) -> Option<Expr> {
    use BinaryOp::*;
    if let Expr::Between {
        low,
        high,
        negated: false,
        ..
    } = p
    {
        let (endpoint_op, bound) = if matches!(edge, Lt | LtEq) {
            (LtEq, high.as_ref())
        } else {
            (GtEq, low.as_ref())
        };
        if let Expr::Literal(v) = bound
            && !v.is_null()
            && v.data_type() == *dt
        {
            let op = match (edge, endpoint_op) {
                (LtEq, LtEq) => LtEq,
                (GtEq, GtEq) => GtEq,
                (Lt | LtEq, Lt | LtEq) => Lt,
                (Gt | GtEq, Gt | GtEq) => Gt,
                _ => return None,
            };
            return Some(goose_ir::binary(target, op, bound.clone()));
        }
        return None;
    }
    if let Expr::InList {
        list,
        negated: false,
        ..
    } = p
        && matches!(edge, Lt | LtEq | Gt | GtEq)
    {
        let want_max = matches!(edge, Lt | LtEq);
        let mut extremum: Option<&ScalarValue> = None;
        for item in list {
            let Expr::Literal(v) = item else {
                return None;
            };
            if v.is_null() {
                continue;
            }
            if v.data_type() != *dt {
                return None;
            }
            match extremum {
                None => extremum = Some(v),
                Some(cur) => {
                    let ord = v.sql_partial_cmp(cur)?;
                    if (want_max && ord.is_gt()) || (!want_max && ord.is_lt()) {
                        extremum = Some(v);
                    }
                }
            }
        }
        let v = extremum?;
        return Some(goose_ir::binary(target, edge, lit(v.clone())));
    }
    let (op, value) = literal_comparison(p, dt)?;
    let op = match (edge, op) {
        (_, Eq) => edge,
        (LtEq, LtEq) => LtEq,
        (GtEq, GtEq) => GtEq,
        (Lt | LtEq, Lt | LtEq) => Lt,
        (Gt | GtEq, Gt | GtEq) => Gt,
        _ => return None,
    };
    Some(goose_ir::binary(target, op, value.clone()))
}

impl ScopeLayer {
    fn matches_ctes(&self, ctes: &[goose_ir::CteDef]) -> bool {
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
fn merge_shifted<T>(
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

#[derive(Clone, Default)]
struct VariantFacts {
    lit_shift: isize,
    col_shift: isize,
    eq_literals: Vec<(isize, Expr)>,
    eq_cols: Vec<(isize, isize)>,
}

impl VariantFacts {
    fn is_empty(&self) -> bool {
        self.eq_literals.is_empty() && self.eq_cols.is_empty()
    }

    fn push_lit(&mut self, slot: usize, lit_expr: Expr) {
        let key = slot as isize - self.lit_shift;
        if !self
            .eq_literals
            .iter()
            .any(|(s, e)| *s == key && same_physical_expr(e, &lit_expr))
        {
            self.eq_literals.push((key, lit_expr));
        }
    }

    fn push_pair(&mut self, a: usize, b: usize) {
        if a == b {
            return;
        }
        let (a, b) = if a < b { (a, b) } else { (b, a) };
        let pair = (a as isize - self.col_shift, b as isize - self.col_shift);
        if !self.eq_cols.contains(&pair) {
            self.eq_cols.push(pair);
        }
    }

    fn record_predicate(&mut self, pred: &Expr, schema: &Schema) {
        for c in split_conjunction(pred.clone()) {
            if !super::predicate_pushdown::expr_is_total_for_filter(&c, schema) {
                break;
            }
            let Some(bound_c) = bound(&c, schema) else {
                continue;
            };
            let Expr::BinaryExpr {
                left,
                op: BinaryOp::Eq,
                right,
                ..
            } = &bound_c
            else {
                continue;
            };
            if left.get_type() != DataType::Variant || right.get_type() != DataType::Variant {
                continue;
            }
            if literal(right)
                && let Some(s) = resolved_slot(left, schema)
            {
                self.push_lit(s, (**right).clone());
            } else if literal(left)
                && let Some(s) = resolved_slot(right, schema)
            {
                self.push_lit(s, (**left).clone());
            } else if let (Some(l), Some(r)) =
                (resolved_slot(left, schema), resolved_slot(right, schema))
            {
                self.push_pair(l, r);
            }
        }
    }
}

fn derive_variant_facts(
    plan: &LogicalPlan,
    mut child_facts: Vec<VariantFacts>,
    child_schemas: &[Arc<Schema>],
) -> VariantFacts {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let mut out = child_facts.pop().unwrap_or_default();
            let schema = match child_schemas.first() {
                Some(s) => Cow::Borrowed(s.as_ref()),
                None => input.schema_ref(),
            };
            if schema
                .fields
                .iter()
                .any(|f| f.data_type == DataType::Variant)
            {
                out.record_predicate(predicate, &schema);
            }
            out
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition,
            ..
        } => {
            let mut kids = child_facts.into_iter();
            let mut out = kids.next().unwrap_or_default();
            let right_facts = kids.next().unwrap_or_default();
            let left_schema = match child_schemas.first() {
                Some(s) => Cow::Borrowed(s.as_ref()),
                None => left.schema_ref(),
            };
            let right_schema = match child_schemas.get(1) {
                Some(s) => Cow::Borrowed(s.as_ref()),
                None => right.schema_ref(),
            };
            let has_variant = left_schema
                .fields
                .iter()
                .chain(&right_schema.fields)
                .any(|f| f.data_type == DataType::Variant);
            if out.is_empty() && right_facts.is_empty() && !has_variant {
                return VariantFacts::default();
            }
            let lw = left_schema.len();
            merge_shifted(
                &mut out.eq_literals,
                &mut out.lit_shift,
                right_facts.eq_literals,
                right_facts.lit_shift,
                lw,
                |(s, e), d| (s + d, e),
            );
            merge_shifted(
                &mut out.eq_cols,
                &mut out.col_shift,
                right_facts.eq_cols,
                right_facts.col_shift,
                lw,
                |(a, b), d| (a + d, b + d),
            );
            if has_variant && let Some(cond) = condition {
                out.record_predicate(cond, &left_schema.merge(&right_schema));
            }
            out
        }
        _ => VariantFacts::default(),
    }
}

struct BoundaryInfo<'a> {
    plan: &'a LogicalPlan,
    cached_scope: Option<Rc<ScopeLayer>>,
    slot: usize,
    opaque_single: Option<bool>,
    opaque_multi: Option<bool>,
    exact: Option<&'a ExactDomainMap>,
    props_domain: Option<&'a ProvenDomain>,
}

struct Facts<'a> {
    allow_ineq: bool,
    has_strict_edge: bool,
    // Each edge describes the target relative to the source.
    neighbors: BTreeMap<usize, Vec<(usize, BinaryOp)>>,
    predicates: Vec<(usize, Expr)>,
    seen: HashSet<ExprKey>,
    domains: BTreeMap<usize, ProvenDomain>,
    // Start checks for translated filters at the region boundary, avoiding
    // another walk down the join tree for every inferred predicate.
    boundaries: HashMap<usize, BoundaryInfo<'a>>,
}
impl<'a> Facts<'a> {
    fn new(allow_ineq: bool) -> Self {
        Self {
            allow_ineq,
            has_strict_edge: false,
            neighbors: BTreeMap::new(),
            predicates: Vec::new(),
            seen: HashSet::new(),
            domains: BTreeMap::new(),
            boundaries: HashMap::new(),
        }
    }
    fn edge(&mut self, root_index: &SchemaSlotIndex<'_>, l: &Expr, op: BinaryOp, r: &Expr) {
        use BinaryOp::*;
        if !self.allow_ineq && op != Eq {
            return;
        }
        let ty = l.get_type();
        // Variant equality is transitive for filter propagation (never column substitution),
        // and only when `allow_ineq` permits non-substitutable predicate derivation.
        if ty != r.get_type()
            || (!is_substitutable_eq_type(&ty)
                && !(self.allow_ineq && op == Eq && ty == DataType::Variant))
        {
            return;
        }
        if op != Eq
            && (!matches!(op, Lt | LtEq | Gt | GtEq)
                || matches!(ty, DataType::Boolean | DataType::Null))
        {
            return;
        }
        let key = |e: &Expr| match e {
            Expr::Cast { expr, data_type }
                if self.allow_ineq
                    && op == Eq
                    && data_type.is_integer()
                    && expr.get_type().is_integer()
                    && expr.get_type().widens_to(data_type) =>
            {
                resolved_slot_in(expr, root_index)
            }
            _ => resolved_slot_in(e, root_index),
        };
        if let (Some(l), Some(r)) = (key(l), key(r))
            && (l != r || matches!(op, Lt | Gt))
        {
            if matches!(op, Lt | Gt) {
                self.has_strict_edge = true;
            }
            self.neighbors
                .entry(l)
                .or_default()
                .push((r, op.flip_comparison().unwrap()));
            self.neighbors.entry(r).or_default().push((l, op));
        }
    }
    // A strict edge on a cycle iff an `Lt` edge connects two vertices in the same
    // strongly connected component of the `{Eq, Lt, LtEq}` subgraph (O(V + E) Tarjan SCC).
    fn strict_cycle(&self) -> bool {
        use BinaryOp::*;
        if !self.has_strict_edge || self.neighbors.is_empty() {
            return false;
        }
        let n = self.neighbors.len();
        let mut index = HashMap::<usize, usize>::with_capacity(n);
        let mut lowlink = HashMap::<usize, usize>::with_capacity(n);
        let mut on_stack = HashSet::<usize>::with_capacity(n);
        let mut comp = HashMap::<usize, usize>::with_capacity(n);
        let mut tarjan_stack = Vec::<usize>::with_capacity(n);
        let mut dfs = Vec::<(usize, usize)>::new();
        let mut next_index = 0usize;
        let mut next_comp = 0usize;

        for &start in self.neighbors.keys() {
            if index.contains_key(&start) {
                continue;
            }
            index.insert(start, next_index);
            lowlink.insert(start, next_index);
            next_index += 1;
            tarjan_stack.push(start);
            on_stack.insert(start);
            dfs.push((start, 0));
            while let Some((v, cursor)) = dfs.last_mut() {
                let v = *v;
                let edges = self.neighbors.get(&v).map(Vec::as_slice).unwrap_or(&[]);
                if *cursor < edges.len() {
                    let (w, op) = edges[*cursor];
                    *cursor += 1;
                    if !matches!(op, Eq | Lt | LtEq) {
                        continue;
                    }
                    match index.entry(w) {
                        std::collections::hash_map::Entry::Vacant(e) => {
                            e.insert(next_index);
                            lowlink.insert(w, next_index);
                            next_index += 1;
                            tarjan_stack.push(w);
                            on_stack.insert(w);
                            dfs.push((w, 0));
                        }
                        std::collections::hash_map::Entry::Occupied(e) => {
                            if on_stack.contains(&w) {
                                let wi = *e.get();
                                let lv = lowlink.get_mut(&v).unwrap();
                                if wi < *lv {
                                    *lv = wi;
                                }
                            }
                        }
                    }
                } else {
                    dfs.pop();
                    if let Some(&(parent, _)) = dfs.last() {
                        let lv = lowlink[&v];
                        let lp = lowlink.get_mut(&parent).unwrap();
                        if lv < *lp {
                            *lp = lv;
                        }
                    }
                    if lowlink[&v] == index[&v] {
                        let cid = next_comp;
                        next_comp += 1;
                        while let Some(w) = tarjan_stack.pop() {
                            on_stack.remove(&w);
                            comp.insert(w, cid);
                            if w == v {
                                break;
                            }
                        }
                    }
                }
            }
        }
        for (&src, edges) in &self.neighbors {
            let Some(&sc) = comp.get(&src) else {
                continue;
            };
            for &(dst, op) in edges {
                if op == Lt && comp.get(&dst) == Some(&sc) {
                    return true;
                }
            }
        }
        false
    }

    #[stacksafe::stacksafe]
    fn record(&mut self, root_index: &SchemaSlotIndex<'_>, p: &Expr) {
        if let Expr::BinaryExpr {
            left,
            op: BinaryOp::And,
            right,
            ..
        } = p
        {
            self.record(root_index, left);
            self.record(root_index, right);
            return;
        }
        if let Expr::BinaryExpr {
            left, op, right, ..
        } = p
        {
            self.edge(root_index, left, *op, right);
        }
        if let Some(i) = constrained_column_in(p, root_index)
            && ExprKey::with_index(p, root_index).is_some_and(|k| self.seen.insert(k))
        {
            self.predicates.push((i, p.clone()));
        }
    }
    #[stacksafe::stacksafe]
    fn collect(
        &mut self,
        p: &'a LogicalPlan,
        scope: &mut Scope,
        root_index: &SchemaSlotIndex<'_>,
        joins_safe: bool,
        view: PropView<'a>,
    ) {
        let root = root_index.schema();
        match p {
            LogicalPlan::Filter { input, predicate } => {
                let child_view = view.child(0);
                let in_schema = match child_view.schema() {
                    Some(s) => Cow::Borrowed(s),
                    None => input.schema_ref(),
                };
                let same_as_root = std::ptr::eq(in_schema.as_ref(), root);
                let mut saw_fallible = false;
                for_each_conjunct_ref(predicate, &mut |c| {
                    if !super::predicate_pushdown::expr_is_total_for_filter(c, &in_schema) {
                        saw_fallible = true;
                        return false;
                    }
                    let pred = if same_as_root {
                        bound_in_root_indexed(c, root_index, root_index)
                    } else {
                        bound_in_root_from_schema(c, &in_schema, root_index)
                    };
                    if let Some(pred) = pred {
                        self.record(root_index, &pred);
                    }
                    if self.allow_ineq {
                        for box_pred in super::disjunction::scan_bounds(c, &in_schema) {
                            let pred = if same_as_root {
                                bound_in_root_indexed(&box_pred, root_index, root_index)
                            } else {
                                bound_in_root_from_schema(&box_pred, &in_schema, root_index)
                            };
                            if let Some(pred) = pred {
                                self.record(root_index, &pred);
                            }
                        }
                    }
                    true
                });
                // A total filter can still read proven domains at a projection boundary.
                if !saw_fallible
                    && (joins_safe
                        || (!in_region(input) && expr_is_infallible(predicate, Some(&in_schema))))
                {
                    self.collect(input, scope, root_index, joins_safe, child_view);
                }
            }
            LogicalPlan::Join {
                left,
                right,
                kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                condition,
                schema,
                ..
            } if joins_safe => {
                let left_view = view.child(0);
                let right_view = view.child(1);
                if let Some(cond) = condition {
                    let ls = match left_view.schema() {
                        Some(s) => Cow::Borrowed(s),
                        None => left.schema_ref(),
                    };
                    let rs = match right_view.schema() {
                        Some(s) => Cow::Borrowed(s),
                        None => right.schema_ref(),
                    };
                    let owned_merged;
                    let join_schema: &Schema = if schema.len() == ls.len() + rs.len()
                        && schema.fields[..ls.len()] == ls.fields
                        && schema.fields[ls.len()..] == rs.fields
                    {
                        schema
                    } else {
                        owned_merged = ls.merge(&rs);
                        &owned_merged
                    };
                    let pred = if std::ptr::eq(join_schema, root) {
                        bound_in_root_indexed(cond, root_index, root_index)
                    } else {
                        bound_in_root_from_schema(cond, join_schema, root_index)
                    };
                    if let Some(pred) = pred {
                        self.record(root_index, &pred);
                    }
                }
                self.collect(left, scope, root_index, true, left_view);
                self.collect(right, scope, root_index, true, right_view);
            }
            LogicalPlan::TableScan(spec) => {
                for filter in &spec.filters {
                    let mut saw_fallible = false;
                    for_each_conjunct_ref(filter, &mut |c| {
                        if !super::predicate_pushdown::expr_is_total_for_filter(c, &spec.schema) {
                            saw_fallible = true;
                            return false;
                        }
                        if let Some(pred) = bound_in_root_from_schema(c, &spec.schema, root_index) {
                            self.record(root_index, &pred);
                        }
                        if self.allow_ineq {
                            for box_pred in super::disjunction::scan_bounds(c, &spec.schema) {
                                if let Some(pred) =
                                    bound_in_root_from_schema(&box_pred, &spec.schema, root_index)
                                {
                                    self.record(root_index, &pred);
                                }
                            }
                        }
                        true
                    });
                    if saw_fallible {
                        break;
                    }
                }
                let schema = match view.schema() {
                    Some(s) => Cow::Borrowed(s),
                    None => p.schema_ref(),
                };
                if let Some(props) = view.props() {
                    for i in 0..schema.len() {
                        if let Some((output, _)) =
                            child_slot_in_root_indexed(&schema, i, root_index)
                            && let Some(d) = props.domain(i)
                        {
                            let d = compact(d.clone());
                            self.domains
                                .entry(output)
                                .and_modify(|old| tighten_known(old, &d))
                                .or_insert(d);
                        }
                    }
                }
            }
            LogicalPlan::Union { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Aggregate { .. } => {
                let schema = match view.schema() {
                    Some(s) => std::borrow::Cow::Borrowed(s),
                    None => p.schema_ref(),
                };
                let owned;
                let props = match view.props() {
                    Some(cached) => cached,
                    None => {
                        owned = LogicalProperties::in_scope_mut(p, scope);
                        &owned
                    }
                };
                let root_col = |i: usize| child_slot_in_root_indexed(&schema, i, root_index);
                for i in 0..schema.len() {
                    if let Some((output, _)) = root_col(i) {
                        self.boundaries.insert(
                            output,
                            BoundaryInfo {
                                plan: p,
                                cached_scope: view.cte_scope(),
                                slot: i,
                                opaque_single: view.slot_opaque_single(i),
                                opaque_multi: view.slot_opaque_multi(i),
                                exact: view.exact_domains(),
                                props_domain: view.props().and_then(|pr| pr.domain(i)),
                            },
                        );
                        if let Some(d) = props.domain(i) {
                            self.domains.insert(output, compact(d.clone()));
                        }
                        if self.allow_ineq {
                            for pred in restrictions(props, i, root, output) {
                                self.record(root_index, &pred);
                            }
                        }
                    }
                }
                if self.allow_ineq {
                    for class in &props.equivalences {
                        for pair in class.windows(2) {
                            if let (Some((_, a)), Some((_, b))) =
                                (root_col(pair[0]), root_col(pair[1]))
                            {
                                self.edge(root_index, &a, BinaryOp::Eq, &b);
                            }
                        }
                    }
                    if let Some(vf) = view.variant_facts() {
                        for (slot_idx, lit_expr) in &vf.eq_literals {
                            if let Ok(slot_idx) = usize::try_from(*slot_idx + vf.lit_shift)
                                && let Some((_, col)) = root_col(slot_idx)
                            {
                                self.record(root_index, &col.eq(lit_expr.clone()));
                            }
                        }
                        for &(a, b) in &vf.eq_cols {
                            if let (Ok(a), Ok(b)) = (
                                usize::try_from(a + vf.col_shift),
                                usize::try_from(b + vf.col_shift),
                            ) && let (Some((_, fa)), Some((_, fb))) = (root_col(a), root_col(b))
                            {
                                self.edge(root_index, &fa, BinaryOp::Eq, &fb);
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }
}
fn key_constraints(
    plan: &LogicalPlan,
    props: &LogicalProperties,
    i: usize,
    include_properties: bool,
) -> Vec<Expr> {
    let schema = plan.schema_ref();
    let mut direct = constraints(plan, i, !include_properties);
    if !include_properties {
        return direct;
    }
    let known = direct
        .iter()
        .filter_map(|p| ProvenDomain::from_predicate(p, &schema).map(|(_, d)| d))
        .map(compact)
        .reduce(|a, b| {
            #[cfg(feature = "test-utils")]
            TEST_KEY_INTERVALS.with(|c| c.set(c.get() + a.ranges().len() + b.ranges().len()));
            compact(a.intersect(&b))
        });
    for pred in restrictions(props, i, &schema, i) {
        if let Some((_, d)) = ProvenDomain::from_predicate(&pred, &schema)
            && !known.as_ref().is_some_and(|old| old.is_subset_of(&d))
        {
            direct.push(pred);
        }
    }
    direct
}

fn bare_resolves(schema: &Schema, i: usize) -> bool {
    schema
        .fields
        .get(i)
        .is_some_and(|f| slot(&goose_ir::col_ref(f), schema) == Some(i))
}

// Return restrictions on the rows that reach an output column. Only descend through
// operators which preserve that column's values, including nonempty grouping keys.
// When `bare_only` is true (fallible destination), exclude constraints newly enabled
// by qualified duplicate-slot resolution so error preservation matches baseline behavior.
#[stacksafe::stacksafe]
fn constraints(plan: &LogicalPlan, key: usize, bare_only: bool) -> Vec<Expr> {
    let mut out = Vec::new();
    match plan {
        LogicalPlan::TableScan(spec) => {
            let scan_schema = spec.projected_schema();
            if !bare_only || bare_resolves(&scan_schema, key) {
                for filter in &spec.filters {
                    out.extend(
                        split_conjunction(filter.clone())
                            .into_iter()
                            .filter_map(|p| bound(&p, &scan_schema))
                            .filter(|p| constrained_column(p, &scan_schema) == Some(key)),
                    );
                }
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            let input_schema = input.schema_ref();
            if !bare_only || bare_resolves(&input_schema, key) {
                out.extend(
                    split_conjunction(predicate.clone())
                        .into_iter()
                        .filter_map(|p| bound(&p, &input_schema))
                        .filter(|p| constrained_column(p, &input_schema) == Some(key)),
                );
            }
            out.extend(constraints(input, key, bare_only));
        }
        LogicalPlan::WithCtes { body: input, .. } => out.extend(constraints(input, key, bare_only)),
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        }
        | LogicalPlan::Aggregate {
            input,
            group_exprs: exprs,
            schema,
            ..
        } => {
            if matches!(
                plan,
                LogicalPlan::Aggregate {
                    default_groups,
                    grouping_sets,
                    ..
                } if !default_groups.is_empty()
                    || (!grouping_sets.is_empty()
                        && !grouping_sets.iter().all(|s| s.keys.contains(&key)))
            ) {
                return out;
            }
            if bare_only && !bare_resolves(schema, key) {
                return out;
            }
            if let Some(expr) = exprs.get(key)
                && let Some(target) = resolved_col_ref(schema, key)
            {
                let target_field = schema.field(key);
                if let Expr::Literal(val) = expr {
                    if !val.is_null()
                        && is_substitutable_eq_type(&target_field.data_type)
                        && val.data_type() == target_field.data_type
                    {
                        out.push(target.eq(lit(val.clone())));
                    }
                } else if let Some(src) = resolved_slot(expr, &input.schema_ref()) {
                    let in_schema = input.schema_ref();
                    if !bare_only || bare_resolves(&in_schema, src) {
                        out.extend(
                            constraints(input, src, bare_only)
                                .into_iter()
                                .map(|p| rename_constraint(p, &target)),
                        );
                    }
                }
            }
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } => {
            let width = left.schema_ref().len();
            if key < width
                && matches!(
                    join_type,
                    JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
                )
            {
                out.extend(constraints(left, key, bare_only));
            }
            if key >= width && matches!(join_type, JoinType::Inner | JoinType::Right) {
                out.extend(constraints(right, key - width, bare_only));
            }
        }
        _ => {}
    }
    out
}
fn rename_constraint(p: Expr, target: &Expr) -> Expr {
    transform_expr_up(p, &mut |e| {
        Ok(if column_id(&e).is_some() {
            Transformed::yes(target.clone())
        } else {
            Transformed::no(e)
        })
    })
    .unwrap()
    .data
}

pub(crate) mod types {
    use super::*;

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
pub(super) use types::Enforced;
use types::*;

impl DirectConsts {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, slot: usize) -> Option<&ScalarValue> {
        self.entries.get(&(slot as isize - self.shift))
    }

    fn insert(&mut self, slot: usize, val: ScalarValue) {
        self.entries.insert(slot as isize - self.shift, val);
    }

    fn shift_by(&mut self, delta: usize) {
        self.shift += delta as isize;
    }

    fn merge_join(mut l: Self, mut r: Self, lw: usize) -> Self {
        r.shift_by(lw);
        if l.entries.len() < r.entries.len() {
            std::mem::swap(&mut l, &mut r);
        }
        let diff = r.shift - l.shift;
        for (k, v) in r.entries {
            l.entries.insert(k + diff, v);
        }
        l
    }
}

pub(crate) fn derive_direct_consts(
    plan: &LogicalPlan,
    mut children: Vec<DirectConsts>,
) -> DirectConsts {
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            // Only singletons escape this pass. Keep small gaps for narrow
            // ranges, then widen so a later equality can still prove a value.
            let mut out = children.pop().unwrap_or_default();
            let schema = input.schema_ref();
            let mut domains = HashMap::<usize, ProvenDomain>::new();
            for c in split_conjunction(predicate.clone()) {
                if let Some(bound_c) = bound(&c, &schema)
                    && let Some((slot, d)) = ProvenDomain::from_predicate(&bound_c, &schema)
                {
                    let d = compact(d);
                    domains
                        .entry(slot)
                        .and_modify(|old| {
                            #[cfg(feature = "test-utils")]
                            TEST_DIRECT_CONST_INTERVALS.with(|c| {
                                c.set(c.get() + old.ranges().len() + d.ranges().len());
                            });
                            *old = compact(old.intersect(&d));
                        })
                        .or_insert(d);
                }
            }
            for (slot, d) in domains {
                let dt = &schema.field(slot).data_type;
                if is_substitutable_eq_type(dt)
                    && let Some(val) = d.singleton_literal()
                    && !val.is_null()
                    && val.data_type() == *dt
                {
                    out.insert(slot, val);
                }
            }
            out
        }
        LogicalPlan::WithCtes { .. } => children.pop().unwrap_or_default(),
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        }
        | LogicalPlan::Aggregate {
            input,
            group_exprs: exprs,
            schema,
            ..
        } => {
            if matches!(
                plan,
                LogicalPlan::Aggregate {
                    default_groups,
                    grouping_sets,
                    ..
                } if !default_groups.is_empty() || !grouping_sets.is_empty()
            ) {
                return DirectConsts::new();
            }
            let child = children.pop().unwrap_or_default();
            let in_schema = input.schema_ref();
            let mut out = DirectConsts::new();
            for (i, expr) in exprs.iter().enumerate() {
                let Some(target) = schema.fields.get(i) else {
                    continue;
                };
                if !is_substitutable_eq_type(&target.data_type) {
                    continue;
                }
                match expr {
                    Expr::Literal(val) if !val.is_null() && val.data_type() == target.data_type => {
                        out.insert(i, val.clone());
                    }
                    other => {
                        if let Some(src) = resolved_slot(other, &in_schema)
                            && let Some(val) = child.get(src)
                            && val.data_type() == target.data_type
                        {
                            out.insert(i, val.clone());
                        }
                    }
                }
            }
            out
        }
        LogicalPlan::Join {
            left,
            kind: goose_ir::JoinKind::Regular(join_type),
            ..
        } => {
            let mut kids = children.into_iter();
            let l = kids.next().unwrap_or_default();
            let mut r = kids.next().unwrap_or_default();
            let lw = left.schema_ref().len();
            // Match `constraints()` join-kind restrictions (Cross is excluded).
            match join_type {
                JoinType::Inner => DirectConsts::merge_join(l, r, lw),
                JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti => l,
                JoinType::Right => {
                    r.shift_by(lw);
                    r
                }
                _ => DirectConsts::new(),
            }
        }
        _ => DirectConsts::new(),
    }
}

fn derive_direct_if_needed(
    plan: &LogicalPlan,
    children: Vec<DirectConsts>,
    allow_ineq: bool,
) -> DirectConsts {
    if allow_ineq {
        DirectConsts::new()
    } else {
        derive_direct_consts(plan, children)
    }
}

fn derive_post_rewrite_direct(
    rewritten: &LogicalPlan,
    transformed: bool,
    child_directs: Vec<DirectConsts>,
    allow_ineq: bool,
) -> DirectConsts {
    if allow_ineq {
        return DirectConsts::new();
    }
    if transformed {
        if let LogicalPlan::Filter { input, .. } = rewritten {
            let base = derive_direct_consts(input, child_directs);
            derive_direct_consts(rewritten, vec![base])
        } else {
            DirectConsts::new()
        }
    } else {
        derive_direct_consts(rewritten, child_directs)
    }
}

fn drop_redundant_const_join_keys(
    plan: &mut LogicalPlan,
    ls: &Schema,
    rs: &Schema,
    lc: &HashMap<usize, ScalarValue>,
    rc: &HashMap<usize, ScalarValue>,
) -> bool {
    let LogicalPlan::Join {
        kind: goose_ir::JoinKind::Regular(join_type),
        condition,
        ..
    } = plan
    else {
        return false;
    };
    if !matches!(
        join_type,
        JoinType::Inner
            | JoinType::Left
            | JoinType::Right
            | JoinType::Full
            | JoinType::LeftSemi
            | JoinType::LeftAnti
    ) || condition.is_none()
        || (lc.is_empty() && rc.is_empty())
    {
        return false;
    }
    let (on, residual) =
        super::bindings::split_join_condition_infallible(condition.as_ref(), ls, rs);
    if on.len() < 2 {
        return false;
    }
    let orig_len = on.len();
    let mut kept = Vec::with_capacity(orig_len);
    let mut dropped = false;
    for (idx, pair) in on.into_iter().enumerate() {
        let remaining = orig_len - idx - 1;
        let same_const = matches!(
            (
                expression_constant(&pair.0, ls, lc),
                expression_constant(&pair.1, rs, rc),
            ),
            (Some(lv), Some(rv)) if lv == rv && lv.data_type() == rv.data_type()
        );
        if same_const && kept.len() + remaining >= 1 {
            dropped = true;
        } else {
            kept.push(pair);
        }
    }
    if dropped {
        *condition = goose_ir::join_condition(kept, residual);
    }
    dropped
}

struct ConstRewriteCustom {
    plan: LogicalPlan,
    safe: bool,
    props: LogicalProperties,
    schema: Arc<Schema>,
    enforced: EnforcedFacts,
    direct_consts: DirectConsts,
    variant_facts: VariantFacts,
    cte_scope: Option<Rc<ScopeLayer>>,
}

#[expect(
    clippy::too_many_arguments,
    reason = "in-place constant rewrites reuse all bottom-up child summaries from propagate"
)]
fn apply_constant_rewrites(
    plan: &mut LogicalPlan,
    allow_ineq: bool,
    orig_safe: bool,
    child_props: &mut Vec<LogicalProperties>,
    child_schemas: &[Arc<Schema>],
    child_safes: &[bool],
    child_enforced: &mut Vec<EnforcedFacts>,
    child_directs: &mut Vec<DirectConsts>,
    child_variants: &mut Vec<VariantFacts>,
    child_scopes: &mut Vec<Option<Rc<ScopeLayer>>>,
    forwarded_scope: Option<Rc<ScopeLayer>>,
) -> Result<(bool, Option<ConstRewriteCustom>), goose_ir::IrError> {
    match plan {
        // Even an empty branch can prevent a filter from entering a fallible
        // sibling. Check all branches before changing the set of inputs.
        LogicalPlan::Union { inputs, schema }
            if allow_ineq
                && child_props.iter().zip(child_safes).all(|(prop, safe)| {
                    #[cfg(feature = "test-utils")]
                    TEST_UNION_BRANCH_CHECKS.with(|c| c.set(c.get() + 1));
                    prop.infallible || *safe
                }) =>
        {
            let orig_len = inputs.len();
            let mut kept_inputs = Vec::with_capacity(orig_len);
            let mut kept_props = Vec::with_capacity(orig_len);
            let mut kept_schemas = Vec::with_capacity(orig_len);
            let mut kept_safes = Vec::with_capacity(orig_len);
            let mut kept_enforced = Vec::with_capacity(orig_len);
            let mut kept_directs = Vec::with_capacity(orig_len);
            let mut kept_variants = Vec::with_capacity(orig_len);
            let mut kept_scopes = Vec::with_capacity(orig_len);
            for (((((((branch, prop), cschema), csafe), cenf), cdir), cvar), cscope) in
                std::mem::take(inputs)
                    .into_iter()
                    .zip(std::mem::take(child_props))
                    .zip(child_schemas.iter().cloned())
                    .zip(child_safes.iter().copied())
                    .zip(std::mem::take(child_enforced))
                    .zip(std::mem::take(child_directs))
                    .zip(std::mem::take(child_variants))
                    .zip(std::mem::take(child_scopes))
            {
                if !prop.is_contradictory() {
                    kept_inputs.push(branch);
                    kept_props.push(prop);
                    kept_schemas.push(cschema);
                    kept_safes.push(csafe);
                    kept_enforced.push(cenf);
                    kept_directs.push(cdir);
                    kept_variants.push(cvar);
                    kept_scopes.push(cscope);
                }
            }
            if kept_inputs.len() == orig_len {
                *inputs = kept_inputs;
                *child_props = kept_props;
                *child_enforced = kept_enforced;
                *child_directs = kept_directs;
                *child_variants = kept_variants;
                *child_scopes = kept_scopes;
                return Ok((false, None));
            }
            if kept_inputs.is_empty() {
                let empty = LogicalPlan::empty(schema.clone());
                let props = LogicalProperties::from_children(&empty, vec![]);
                let out_schema = props.schema.clone().expect("derived schema");
                return Ok((
                    true,
                    Some(ConstRewriteCustom {
                        plan: empty,
                        safe: true,
                        props,
                        schema: out_schema,
                        enforced: EnforcedFacts::default(),
                        direct_consts: DirectConsts::new(),
                        variant_facts: VariantFacts::default(),
                        cte_scope: None,
                    }),
                ));
            }
            if kept_inputs.len() == 1 {
                // A one-input union still supplies the output column identities.
                let only_schema_ref = kept_inputs[0].schema_ref();
                let unwrapped = *only_schema_ref == *schema
                    && only_schema_ref
                        .fields
                        .iter()
                        .zip(&schema.fields)
                        .all(|(a, b)| a.qualifier == b.qualifier);
                drop(only_schema_ref);
                if unwrapped {
                    let only_branch = kept_inputs.pop().unwrap();
                    let only_prop = kept_props.pop().unwrap();
                    let only_schema = kept_schemas.pop().unwrap();
                    return Ok((
                        true,
                        Some(ConstRewriteCustom {
                            plan: only_branch,
                            safe: kept_safes[0],
                            props: only_prop,
                            schema: only_schema,
                            enforced: kept_enforced.pop().unwrap(),
                            direct_consts: kept_directs.pop().unwrap(),
                            variant_facts: kept_variants.pop().unwrap(),
                            cte_scope: kept_scopes.pop().unwrap(),
                        }),
                    ));
                }
            }
            *inputs = kept_inputs;
            let union_plan = std::mem::replace(plan, LogicalPlan::empty(Schema::empty()));
            let props = LogicalProperties::from_children(&union_plan, kept_props);
            let out_schema = props.schema.clone().expect("derived schema");
            let enforced = derive_enforced_state(
                &union_plan,
                kept_enforced,
                &kept_schemas,
                &out_schema,
                false,
            );
            Ok((
                true,
                Some(ConstRewriteCustom {
                    plan: union_plan,
                    safe: kept_safes.iter().all(|&s| s),
                    props,
                    schema: out_schema,
                    enforced,
                    direct_consts: DirectConsts::new(),
                    variant_facts: VariantFacts::default(),
                    cte_scope: None,
                }),
            ))
        }
        LogicalPlan::Project { exprs, schema, .. } => {
            let in_consts = &child_props[0].constants;
            if in_consts.is_empty() {
                return Ok((false, None));
            }
            let in_direct = &child_directs[0];
            let in_schema = child_schemas[0].as_ref();
            let mut changed = false;
            for (expr, field) in exprs.iter_mut().zip(&schema.fields) {
                let orig = expr.take();
                let res = transform_expr_up(orig.clone(), &mut |e| {
                    if let Expr::Column { .. } = &e
                        && let Some(slot) = super::bindings::slot(&e, in_schema)
                        && let Some(val) = in_consts.get(&slot)
                        && (allow_ineq || in_direct.get(slot) == Some(val))
                    {
                        let in_f = in_schema.field(slot);
                        if is_substitutable_eq_type(&in_f.data_type)
                            && val.data_type() == in_f.data_type
                        {
                            return Ok(Transformed::yes(lit(val.clone())));
                        }
                    }
                    Ok(Transformed::no(e))
                })?;
                // Skip substitutions that alter the expression's inferred return type
                // (e.g. replacing a dynamic scale column in ROUND(decimal, n) with a
                // literal).
                if res.transformed
                    && res.data.data_type(in_schema).ok().as_ref() == Some(&field.data_type)
                {
                    changed = true;
                    *expr = res.data;
                } else {
                    *expr = orig;
                }
            }
            Ok((changed, None))
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        } if default_groups.is_empty() && grouping_sets.is_empty() && group_exprs.len() >= 2 => {
            let in_consts = &child_props[0].constants;
            let in_direct = &child_directs[0];
            let in_schema = child_schemas[0].as_ref();
            let mut const_slots: Vec<Option<ScalarValue>> = Vec::with_capacity(group_exprs.len());
            let mut const_count = 0usize;
            for (i, g) in group_exprs.iter().enumerate() {
                let c = expression_constant(g, in_schema, in_consts)
                    .cloned()
                    .filter(|v| {
                        v.data_type() == schema.field(i).data_type
                            && (allow_ineq
                                || matches!(g, Expr::Literal(lv) if lv == v)
                                || resolved_slot(g, in_schema)
                                    .is_some_and(|s| in_direct.get(s) == Some(v)))
                    });
                if c.is_some() {
                    const_count += 1;
                }
                const_slots.push(c);
            }
            if const_count > 0
                && const_count < group_exprs.len()
                && let Some(mut proj_exprs) = (0..schema.len())
                    .map(|i| resolved_col_ref(schema, i))
                    .collect::<Option<Vec<_>>>()
            {
                let orig_schema = schema.clone();
                let mut kept_groups = Vec::with_capacity(group_exprs.len() - const_count);
                let mut kept_fields = Vec::with_capacity(orig_schema.len() - const_count);
                let old_groups = std::mem::take(group_exprs);
                for (i, (g, c)) in old_groups.into_iter().zip(const_slots).enumerate() {
                    let orig_f = orig_schema.field(i);
                    if let Some(val) = c {
                        let e = lit(val);
                        proj_exprs[i] = e;
                    } else {
                        kept_groups.push(g);
                        kept_fields.push(orig_f.clone());
                    }
                }
                kept_fields
                    .extend_from_slice(&orig_schema.fields[kept_groups.len() + const_count..]);
                let agg = LogicalPlan::Aggregate {
                    input: Box::new(input.take()),
                    group_exprs: kept_groups,
                    grouping_sets: vec![],
                    aggr_exprs: std::mem::take(aggr_exprs),
                    default_groups: vec![],
                    schema: Schema::new(kept_fields),
                };
                let agg_props = LogicalProperties::from_children(&agg, std::mem::take(child_props));
                let agg_schema = agg_props.schema.clone().expect("derived schema");
                let agg_enforced = derive_enforced_state(
                    &agg,
                    std::mem::take(child_enforced),
                    child_schemas,
                    &agg_schema,
                    false,
                );
                let agg_direct =
                    derive_direct_if_needed(&agg, std::mem::take(child_directs), allow_ineq);
                let proj = LogicalPlan::Project {
                    input: Box::new(agg),
                    exprs: proj_exprs,
                    schema: orig_schema,
                };
                let proj_props = LogicalProperties::from_children(&proj, vec![agg_props]);
                let proj_schema = proj_props.schema.clone().expect("derived schema");
                let proj_enforced = derive_enforced_state(
                    &proj,
                    vec![agg_enforced],
                    &[agg_schema],
                    &proj_schema,
                    false,
                );
                let proj_direct = derive_direct_if_needed(&proj, vec![agg_direct], allow_ineq);
                Ok((
                    true,
                    Some(ConstRewriteCustom {
                        plan: proj,
                        safe: orig_safe,
                        props: proj_props,
                        schema: proj_schema,
                        enforced: proj_enforced,
                        direct_consts: proj_direct,
                        variant_facts: VariantFacts::default(),
                        cte_scope: forwarded_scope,
                    }),
                ))
            } else {
                Ok((false, None))
            }
        }
        _ => Ok((false, None)),
    }
}

#[derive(Clone, Copy)]
struct KeyBoundFlags {
    reverse: bool,
    allow_ineq: bool,
    target_infallible: bool,
}

fn propagate_key_bounds(
    (source, source_props): (&LogicalPlan, &LogicalProperties),
    (target, target_props): (&mut LogicalPlan, &mut LogicalProperties),
    condition: Option<&Expr>,
    asof_edge: Option<(&Expr, &Expr, BinaryOp)>,
    flags: KeyBoundFlags,
    scope: &mut Scope,
) -> Result<bool, goose_ir::IrError> {
    let KeyBoundFlags {
        reverse,
        allow_ineq,
        target_infallible,
    } = flags;
    let mut pending = Vec::new();
    let mut seen = HashSet::new();
    let mut keys = HashSet::new();
    // Charge candidates before checking the destination so the same prefix
    // is considered on every pass, even after the first batch was installed.
    let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES;
    let (src_schema, dst_schema) = (source.schema(), target.schema());
    let (l, r) = if reverse {
        (&dst_schema, &src_schema)
    } else {
        (&src_schema, &dst_schema)
    };
    if !join_exprs_safe(l, r, condition) {
        return Ok(false);
    }
    let (on, residual) = super::bindings::split_join_condition_infallible(condition, l, r);
    // Collect `(src_slot, dst_slot, edge_op)` where `edge_op` relates `dst <edge_op> src`.
    let mut edges: Vec<(usize, usize, BinaryOp)> = Vec::with_capacity(on.len() + 2);
    for (a, b) in &on {
        let (from, to) = if reverse { (b, a) } else { (a, b) };
        if let (Some(li), Some(ri)) = (
            resolved_slot(from, &src_schema),
            resolved_slot(to, &dst_schema),
        ) {
            edges.push((li, ri, BinaryOp::Eq));
        }
    }
    if allow_ineq && target_infallible {
        if let Some(res) = residual {
            for term in split_conjunction(res) {
                if let Expr::BinaryExpr {
                    left,
                    op: op @ (BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq),
                    right,
                    ..
                } = &term
                {
                    if let (Some(li), Some(ri)) = (
                        resolved_slot(left, &src_schema),
                        resolved_slot(right, &dst_schema),
                    ) {
                        if let Some(flipped) = op.flip_comparison() {
                            edges.push((li, ri, flipped));
                        }
                    } else if let (Some(ri), Some(li)) = (
                        resolved_slot(left, &dst_schema),
                        resolved_slot(right, &src_schema),
                    ) {
                        edges.push((li, ri, *op));
                    }
                }
            }
        }
        if let Some((left_time, right_time, op)) = asof_edge
            && !reverse
            && let (Some(li), Some(ri)) = (
                resolved_slot(left_time, &src_schema),
                resolved_slot(right_time, &dst_schema),
            )
            && let Some(flipped) = op.flip_comparison()
        {
            edges.push((li, ri, flipped));
        }
    }
    'keys: for (li, ri, edge_op) in edges {
        let (lf, rf) = (src_schema.field(li), dst_schema.field(ri));
        if lf.data_type != rf.data_type
            || (!is_substitutable_eq_type(&lf.data_type)
                && !(edge_op == BinaryOp::Eq && lf.data_type == DataType::Variant))
        {
            continue;
        }
        if edge_op != BinaryOp::Eq && matches!(lf.data_type, DataType::Boolean | DataType::Null) {
            continue;
        }
        if !target_infallible
            && (!bare_resolves(&src_schema, li) || !bare_resolves(&dst_schema, ri))
        {
            continue;
        }
        if !keys.insert((li, ri, edge_op)) {
            continue;
        }
        if keys.len() > MAX_SUBSTITUTED_PREDICATE_NODES {
            break;
        }
        let preds = key_constraints(source, source_props, li, target_infallible);
        let Some(column) = resolved_col_ref(&dst_schema, ri) else {
            continue;
        };
        for predicate in preds {
            let mut cost = usize::from(budget < MAX_SUBSTITUTED_PREDICATE_NODES);
            if predicate.any_expr(&mut |_| {
                cost += 1;
                cost > budget
            }) {
                break 'keys;
            }
            budget -= cost;
            let implied = if edge_op == BinaryOp::Eq {
                rename_constraint(predicate, &column)
            } else {
                let Some(transferred) =
                    transfer_directed_bound(&predicate, edge_op, &lf.data_type, column.clone())
                else {
                    continue;
                };
                transferred
            };
            if !goose_function::expr_is_infallible(&implied, Some(&dst_schema))
                || !ExprKey::new(&implied, &dst_schema).is_some_and(|key| seen.insert(key))
            {
                continue;
            }
            let should_push =
                if let Some((_, d)) = ProvenDomain::from_predicate(&implied, &dst_schema) {
                    !target_props
                        .domain(ri)
                        .is_some_and(|old| old.is_subset_of(&d))
                } else {
                    rf.data_type == DataType::Variant
                };
            if should_push && enforced(target, &implied, scope) == Enforced::No {
                pending.push(implied);
            }
        }
    }
    let Some(implied) = combine_conjunction(pending) else {
        return Ok(false);
    };
    if !super::predicate_pushdown::push_implied(target, implied.clone())? {
        return Ok(false);
    }
    if target.is_empty_values() {
        *target_props = LogicalProperties::from_children(target, vec![]);
    } else {
        target_props.min_rows = 0;
        target_props.apply_filter_predicate(&implied, &dst_schema);
        target_props.infallible &= implied.is_infallible();
    }
    Ok(true)
}

// Each substitution has a size limit. Bound the number of distinct proofs
// across all the resulting conjuncts and branches as well.
const MAX_ENFORCED_VISITS: usize = 512;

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

#[derive(Clone, Copy)]
struct Proof<'a> {
    pred: &'a Expr,
    id: u32,
    bytes: usize,
}

impl Default for EnforcedState {
    fn default() -> Self {
        Self::new()
    }
}

impl EnforcedState {
    pub fn new() -> Self {
        Self {
            visits_remaining: MAX_ENFORCED_VISITS,
            bytes_remaining: MAX_PROJECTED_PREDICATE_BYTES,
            pred_interner: HashMap::new(),
            memo: HashMap::new(),
        }
    }

    fn reserve_copy(&mut self, bytes: usize) -> bool {
        if self.visits_remaining == 0 || bytes > self.bytes_remaining {
            return false;
        }
        self.bytes_remaining -= bytes;
        #[cfg(feature = "test-utils")]
        TEST_ENFORCED_COPY_BYTES.set(TEST_ENFORCED_COPY_BYTES.get() + bytes);
        true
    }

    fn substitute<'a>(
        &mut self,
        pred: &Expr,
        replacement: impl Fn(&Expr) -> Option<&'a Expr>,
    ) -> Result<Expr, Enforced> {
        if self.visits_remaining == 0 {
            return Err(Enforced::Exhausted);
        }
        let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES;
        let mut bytes = self.bytes_remaining;
        let Some(mapped) = substitute_columns(pred, replacement, &mut budget, &mut bytes) else {
            return Err(if bytes == 0 {
                Enforced::Exhausted
            } else {
                Enforced::No
            });
        };
        self.reserve_copy(self.bytes_remaining - bytes);
        Ok(mapped)
    }

    // Only enter here for the initial predicate or after substitution.
    // Pass-through edges reuse the borrowed expression and its ID directly.
    fn prove(
        &mut self,
        plan: &LogicalPlan,
        pred: &Expr,
        scope: &mut Scope,
        pending_ctes: &[&[goose_ir::CteDef]],
        cached_scope: Option<&ScopeLayer>,
        active_layer: Option<&ScopeLayer>,
    ) -> Enforced {
        let bytes = predicate_bytes(pred);
        if bytes > MAX_PROJECTED_PREDICATE_BYTES {
            return Enforced::Exhausted;
        }
        let Some(key) = ExprKey::borrowed(pred) else {
            return Enforced::No;
        };
        let id = if let Some(&id) = self.pred_interner.get(&key) {
            id
        } else {
            if !self.reserve_copy(bytes) {
                return Enforced::Exhausted;
            }
            let id = self.pred_interner.len() as u32;
            self.pred_interner.insert(key.into_owned(), id);
            id
        };
        enforced_in_scope(
            plan,
            Proof { pred, id, bytes },
            scope,
            pending_ctes,
            cached_scope,
            active_layer,
            self,
        )
    }
    #[cfg(feature = "test-utils")]
    pub fn prove_root(&mut self, plan: &LogicalPlan, pred: &Expr, scope: &mut Scope) -> Enforced {
        self.prove(plan, pred, scope, &[], None, None)
    }
}

// Predicate pushdown may have translated a bound into a computed expression
// whose domain is no longer visible at the project output.
pub(crate) fn enforced(plan: &LogicalPlan, pred: &Expr, scope: &mut Scope) -> Enforced {
    EnforcedState::new().prove(plan, pred, scope, &[], None, None)
}

fn branch_matches_pred(pred: &Expr, schema: &Schema, branch: &Schema) -> bool {
    !pred.any_expr(&mut |e| match e {
        Expr::Column { .. } => slot(e, schema).is_none_or(|i| {
            slot(e, branch) != Some(i) || schema.field(i).data_type != branch.field(i).data_type
        }),
        Expr::OuterColumn { .. } => true,
        _ => false,
    })
}

fn leading_column_slot(mut expr: &Expr, schema: &Schema) -> Option<usize> {
    loop {
        match expr {
            Expr::Column { .. } => return slot(expr, schema),
            Expr::UnaryExpr { expr: inner, .. }
            | Expr::IsNull(inner)
            | Expr::IsNotNull(inner)
            | Expr::InList { expr: inner, .. }
            | Expr::Between { expr: inner, .. } => expr = inner,
            Expr::BinaryExpr { left, right, .. } => {
                expr = if matches!(**left, Expr::Literal(_)) {
                    right
                } else {
                    left
                };
            }
            _ => return None,
        }
    }
}

#[stacksafe::stacksafe]
fn enforced_in_scope(
    plan: &LogicalPlan,
    proof: Proof<'_>,
    scope: &mut Scope,
    pending_ctes: &[&[goose_ir::CteDef]],
    cached_scope: Option<&ScopeLayer>,
    active_layer: Option<&ScopeLayer>,
    state: &mut EnforcedState,
) -> Enforced {
    // A traversal only descends through bodies, never into CTE definitions.
    // Each plan node therefore has one lexical scope, whether pending or applied.
    let key = (std::ptr::from_ref(plan) as usize, proof.id);
    if let Some(&result) = state.memo.get(&key) {
        return result;
    }
    if state.visits_remaining == 0 {
        return Enforced::Exhausted;
    }
    state.visits_remaining -= 1;
    #[cfg(feature = "test-utils")]
    TEST_ENFORCED_VISITS.set(TEST_ENFORCED_VISITS.get() + 1);
    let result = check_enforced(
        plan,
        proof,
        scope,
        pending_ctes,
        cached_scope,
        active_layer,
        state,
    );
    state.memo.insert(key, result);
    result
}

/// Recognizes filters whose conjuncts reference computed columns pushed into an
/// `Inner`/`Cross` join's input `Project`s (e.g., `__narrow_or_*` flags produced by
/// `NarrowJoinProject`), preventing `PredicatePushdown` from re-emitting the
/// un-narrowed disjunction on subsequent passes.
fn filter_matches_narrowed_join(
    input: &LogicalPlan,
    conjuncts: &[Expr],
    target_pred: &Expr,
    schema: &Schema,
    index: &SchemaSlotIndex<'_>,
    state: &mut EnforcedState,
) -> bool {
    let join_node = match input {
        LogicalPlan::Project {
            input: inner,
            exprs,
            ..
        } if exprs.iter().all(|e| matches!(e, Expr::Column { .. })) => inner.as_ref(),
        other => other,
    };
    let LogicalPlan::Join {
        left,
        right,
        kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
        ..
    } = join_node
    else {
        return false;
    };
    let mut defs: HashMap<goose_ir::ColumnId, &Expr> = HashMap::new();
    for side in [left.as_ref(), right.as_ref()] {
        if let LogicalPlan::Project {
            input: child,
            exprs,
            schema: proj_schema,
        } = side
        {
            let child_schema = child.schema_ref();
            for (expr, field) in exprs.iter().zip(&proj_schema.fields) {
                let inner = expr;
                let id = field.column_id();
                if id.is_bound()
                    && !matches!(inner, Expr::Column { .. })
                    && expr_is_infallible(inner, Some(&child_schema))
                {
                    defs.insert(id, inner);
                }
            }
        }
    }
    if defs.is_empty() {
        return false;
    }
    let uses_def =
        |expr: &Expr| expr.any_expr(&mut |e| column_id(e).is_some_and(|id| defs.contains_key(&id)));
    if !conjuncts.iter().any(uses_def) {
        return false;
    }
    let target_parts = split_conjunction(target_pred.clone());
    let Some(target_keys) = target_parts
        .iter()
        .map(|part| ExprKey::with_index(part, index))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };
    let mut available: HashSet<ExprKey> = conjuncts
        .iter()
        .filter_map(|c| ExprKey::with_index(c, index))
        .collect();
    for c in conjuncts {
        if !uses_def(c) {
            continue;
        }
        let mut budget = MAX_SUBSTITUTED_PREDICATE_NODES;
        let mut exceeded = false;
        let expanded = transform_expr_up(c.clone(), &mut |e| {
            if exceeded {
                return Ok(Transformed::no(e));
            }
            if let Some(id) = column_id(&e)
                && let Some(&replacement) = defs.get(&id)
            {
                let mut added = 0usize;
                replacement.any_expr(&mut |_| {
                    added += 1;
                    added > budget
                });
                if added > budget {
                    exceeded = true;
                    return Ok(Transformed::no(e));
                }
                budget -= added;
                return Ok(Transformed::yes(replacement.clone()));
            }
            Ok(Transformed::no(e))
        });
        if exceeded {
            continue;
        }
        let Ok(expanded) = expanded else {
            continue;
        };
        if !state.reserve_copy(predicate_bytes(&expanded.data)) {
            return false;
        }
        let canonical =
            super::canonicalize::canonicalize_expr_with_index(expanded.data, schema, index, None)
                .map(|r| r.data)
                .ok();
        let Some(canonical) = canonical else {
            continue;
        };
        for part in split_conjunction(canonical) {
            if let Some(key) = ExprKey::with_index(&part, index) {
                available.insert(key);
            }
        }
    }
    target_keys.iter().all(|k| available.contains(k))
}

fn check_enforced(
    plan: &LogicalPlan,
    proof: Proof<'_>,
    scope: &mut Scope,
    pending_ctes: &[&[goose_ir::CteDef]],
    cached_scope: Option<&ScopeLayer>,
    active_layer: Option<&ScopeLayer>,
    state: &mut EnforcedState,
) -> Enforced {
    let pred = proof.pred;
    // Substitution can expose constants, double negations and equalities.
    // Check the same form that pushdown stores at the next boundary.
    if matches!(pred, Expr::Literal(ScalarValue::Boolean(true))) {
        return Enforced::Yes;
    }
    let mapped_enforced =
        |input: &LogicalPlan, mapped: Expr, scope: &mut Scope, state: &mut EnforcedState| {
            normalize_predicate(mapped, &input.schema_ref()).map_or(Enforced::No, |norm| {
                // Factoring can expose terms enforced on different join inputs.
                Enforced::all(split_conjunction(norm.data).iter().map(|part| {
                    state.prove(input, part, scope, pending_ctes, cached_scope, active_layer)
                }))
            })
        };
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let schema = input.schema_ref();
            if same_physical_expr(pred, predicate) && branch_matches_pred(pred, &schema, &schema) {
                return Enforced::Yes;
            }
            if !state.reserve_copy(proof.bytes) {
                return Enforced::Exhausted;
            }
            let conjuncts = split_conjunction(predicate.clone());
            if matches!(
                pred,
                Expr::BinaryExpr {
                    op: BinaryOp::And,
                    ..
                }
            ) {
                // Factoring after substitution can also expose a conjunction.
                let stored: HashSet<_> = conjuncts
                    .iter()
                    .filter_map(|c| ExprKey::new(c, &schema))
                    .collect();
                if split_conjunction(pred.clone())
                    .iter()
                    .all(|part| ExprKey::new(part, &schema).is_some_and(|k| stored.contains(&k)))
                {
                    return Enforced::Yes;
                }
            } else if let Some(key) = ExprKey::new(pred, &schema)
                && conjuncts
                    .iter()
                    .any(|e| ExprKey::new(e, &schema).as_ref() == Some(&key))
            {
                return Enforced::Yes;
            }
            // Match predicates synthesized in non-canonical order against filters that
            // `Canonicalize` has already reordered/folded so multi-pass pushdown and
            // CTE filter propagation converge without re-emitting equivalent terms.
            let index = SchemaSlotIndex::new(&schema);
            let canon_res = super::canonicalize::canonicalize_expr_with_index(
                pred.clone(),
                &schema,
                &index,
                None,
            )
            .ok();
            if let Some(ref canon) = canon_res
                && canon.transformed
                && !same_physical_expr(&canon.data, pred)
            {
                if matches!(canon.data, Expr::Literal(ScalarValue::Boolean(true))) {
                    return Enforced::Yes;
                }
                let canon_parts = split_conjunction(canon.data.clone());
                let stored: HashSet<_> = conjuncts
                    .iter()
                    .filter_map(|c| ExprKey::with_index(c, &index))
                    .collect();
                if canon_parts.iter().all(|part| {
                    ExprKey::with_index(part, &index).is_some_and(|k| stored.contains(&k))
                }) {
                    return Enforced::Yes;
                }
                if canon_parts.len() > 1 {
                    let result = Enforced::all(canon_parts.iter().map(|part| {
                        if ExprKey::with_index(part, &index).is_some_and(|k| stored.contains(&k)) {
                            Enforced::Yes
                        } else {
                            state.prove(
                                input,
                                part,
                                scope,
                                pending_ctes,
                                cached_scope,
                                active_layer,
                            )
                        }
                    }));
                    if result == Enforced::Yes {
                        return Enforced::Yes;
                    }
                }
            }
            let target_expr = canon_res.as_ref().map_or(pred, |c| &c.data);
            if filter_matches_narrowed_join(input, &conjuncts, target_expr, &schema, &index, state)
            {
                return Enforced::Yes;
            }
            if let Some(pred_slot) = leading_column_slot(pred, &schema)
                && conjuncts
                    .iter()
                    .any(|c| leading_column_slot(c, &schema) == Some(pred_slot))
                && let Some((target_slot, target_dom)) = ProvenDomain::from_predicate(pred, &schema)
            {
                const MAX_FILTER_ACC_WORK: usize = 4096;
                let mut acc = ExactSlotDomain::default();
                let mut acc_work = 0usize;
                let mut exhausted = false;
                let mut saw = false;
                for c in &conjuncts {
                    if leading_column_slot(c, &schema) != Some(target_slot) {
                        continue;
                    }
                    if let Some((c_slot, c_dom)) = ProvenDomain::from_predicate(c, &schema)
                        && c_slot == target_slot
                    {
                        if c_dom.is_subset_of(&target_dom) {
                            return Enforced::Yes;
                        }
                        if !exhausted {
                            let step = acc
                                .base
                                .as_ref()
                                .map_or(0, |b| b.ranges().len() + c_dom.ranges().len());
                            acc_work = acc_work.saturating_add(step);
                            if acc_work <= MAX_FILTER_ACC_WORK {
                                acc.record_domain(c_dom);
                                saw = true;
                            } else {
                                exhausted = true;
                            }
                        }
                    }
                }
                #[cfg(feature = "test-utils")]
                TEST_FILTER_ACC_WORK.with(|w| w.set(w.get().saturating_add(acc_work)));
                if exhausted {
                    return Enforced::Exhausted;
                }
                if saw {
                    match acc.implies(&target_dom, None) {
                        Some(true) => return Enforced::Yes,
                        None => return Enforced::Exhausted,
                        Some(false) => {}
                    }
                }
            }
            enforced_in_scope(
                input,
                proof,
                scope,
                pending_ctes,
                cached_scope,
                active_layer,
                state,
            )
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition,
            schema,
        } => {
            if !state.reserve_copy(proof.bytes) {
                return Enforced::Exhausted;
            }
            let norm_pred = positional_key(pred, schema, 0);
            let canon_norm_pred =
                super::canonicalize::canonicalize_expr(pred.clone(), schema, None)
                    .ok()
                    .filter(|c| c.transformed && !same_physical_expr(&c.data, pred))
                    .and_then(|c| positional_key(&c.data, schema, 0));
            let in_condition = condition.as_ref().is_some_and(|cond| {
                split_conjunction(cond.clone()).iter().any(|e| {
                    let Some(ne) = positional_key(e, schema, 0) else {
                        return false;
                    };
                    let matches_target = |np: &Expr| {
                        if same_physical_expr(&ne, np) {
                            return true;
                        }
                        matches!(
                            (&ne, np),
                            (
                                Expr::BinaryExpr {
                                    left: el,
                                    op: BinaryOp::Eq,
                                    right: er,
                                    ..
                                },
                                Expr::BinaryExpr {
                                    left: pl,
                                    op: BinaryOp::Eq,
                                    right: pr,
                                    ..
                                },
                            ) if same_physical_expr(pl, er) && same_physical_expr(pr, el)
                        )
                    };
                    norm_pred.as_ref().is_some_and(matches_target)
                        || canon_norm_pred.as_ref().is_some_and(matches_target)
                })
            });
            if in_condition {
                return Enforced::Yes;
            }
            let width = left.schema_ref().len();
            let mut result = Enforced::No;
            for (side, input) in [left, right].into_iter().enumerate() {
                if pred.any_expr(&mut |e| {
                    matches!(e, Expr::Column { .. })
                        && slot(e, schema).is_none_or(|i| usize::from(i >= width) != side)
                }) {
                    continue;
                }
                // A proof on either eligible input suffices for an inner join.
                match enforced_in_scope(
                    input,
                    proof,
                    scope,
                    pending_ctes,
                    cached_scope,
                    active_layer,
                    state,
                ) {
                    Enforced::Yes => return Enforced::Yes,
                    Enforced::Exhausted => result = Enforced::Exhausted,
                    Enforced::No => {}
                }
            }
            result
        }
        LogicalPlan::Join {
            left,
            kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi | JoinType::LeftAnti),
            ..
        } => enforced_in_scope(
            left,
            proof,
            scope,
            pending_ctes,
            cached_scope,
            active_layer,
            state,
        ),
        LogicalPlan::Union { inputs, schema } => {
            if inputs.is_empty() {
                return Enforced::No;
            }
            // A single miss settles the conjunction. Check leaves first so a
            // deep sibling cannot consume the budget before an obvious miss.
            let leaf = |p: &&LogicalPlan| {
                matches!(
                    p,
                    LogicalPlan::TableScan(_)
                        | LogicalPlan::Values { .. }
                        | LogicalPlan::CteRef { .. }
                )
            };
            let branches = inputs
                .iter()
                .filter(leaf)
                .chain(inputs.iter().filter(|p| !leaf(p)));
            for branch in branches {
                #[cfg(feature = "test-utils")]
                TEST_ENFORCED_BRANCHES.set(TEST_ENFORCED_BRANCHES.get() + 1);
                let target = branch.schema_ref();
                let result = if branch_matches_pred(pred, schema, &target) {
                    enforced_in_scope(
                        branch,
                        proof,
                        scope,
                        pending_ctes,
                        cached_scope,
                        active_layer,
                        state,
                    )
                } else {
                    if !state.reserve_copy(proof.bytes) {
                        return Enforced::Exhausted;
                    }
                    let Some(mapped) = map_columns(pred, |c| branch_column(c, schema, &target))
                    else {
                        return Enforced::No;
                    };
                    mapped_enforced(branch, mapped, scope, state)
                };
                if result != Enforced::Yes {
                    return result;
                }
            }
            Enforced::Yes
        }
        LogicalPlan::Limit { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Window { input, .. } => enforced_in_scope(
            input,
            proof,
            scope,
            pending_ctes,
            cached_scope,
            active_layer,
            state,
        ),
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            default_groups,
            schema,
            ..
        } if default_groups.is_empty() && !group_exprs.is_empty() => {
            if plan.is_distinct_aggregate() {
                return enforced_in_scope(
                    input,
                    proof,
                    scope,
                    pending_ctes,
                    cached_scope,
                    active_layer,
                    state,
                );
            }
            let replacement = |c: &Expr| {
                let i = slot(c, schema)?;
                if !grouping_sets.is_empty() && !grouping_sets.iter().all(|s| s.keys.contains(&i)) {
                    return None;
                }
                group_exprs.get(i)
            };
            match state.substitute(pred, replacement) {
                Ok(mapped) => mapped_enforced(input, mapped, scope, state),
                Err(result) => result,
            }
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let replacement = |c: &Expr| exprs.get(slot(c, schema)?);
            let direct = match state.substitute(pred, replacement) {
                Ok(mapped) => mapped_enforced(input, mapped, scope, state),
                Err(result) => result,
            };
            if direct != Enforced::No || !offset::may_invert(pred, schema, exprs) {
                return direct;
            }
            let mut undo = Vec::new();
            if let Some(layer) = cached_scope {
                layer.apply_to(active_layer, scope, &mut undo);
            }
            for ctes in pending_ctes {
                for def in *ctes {
                    let prev = scope.remove(&def.id);
                    undo.push((def.id, prev));
                    let mut props = LogicalProperties::in_scope_mut(&def.plan, scope);
                    props.infallible |= plan_is_infallible_in_scope_mut(&def.plan, scope);
                    scope.insert(def.id, props);
                }
            }
            let input_props = LogicalProperties::in_scope_mut(input, scope);
            let input_schema = input.schema_ref();
            let result = offset::inverse(pred, schema, exprs, input, &input_props).map_or(
                Enforced::No,
                |inv| {
                    if ProvenDomain::from_predicate(&inv, &input_schema).is_some_and(|(s, d)| {
                        input_props
                            .domain(s)
                            .is_some_and(|existing| existing.is_subset_of(&d))
                    }) {
                        Enforced::Yes
                    } else {
                        state.prove(input, &inv, scope, &[], None, None)
                    }
                },
            );
            restore_scope(scope, undo);
            result
        }
        LogicalPlan::WithCtes { ctes, body } => {
            if let Some(layer) = cached_scope
                && pending_ctes.is_empty()
                && layer.matches_ctes(ctes)
            {
                return enforced_in_scope(
                    body,
                    proof,
                    scope,
                    &[],
                    Some(layer),
                    active_layer,
                    state,
                );
            }
            let mut next = Vec::with_capacity(pending_ctes.len() + 1);
            next.extend_from_slice(pending_ctes);
            next.push(ctes.as_slice());
            enforced_in_scope(body, proof, scope, &next, cached_scope, active_layer, state)
        }
        LogicalPlan::TableScan(spec) if !spec.filters.is_empty() => {
            let schema = spec.projected_schema();
            if !state.reserve_copy(proof.bytes) {
                return Enforced::Exhausted;
            }
            let conjuncts: Vec<Expr> = spec
                .filters
                .iter()
                .cloned()
                .flat_map(split_conjunction)
                .collect();
            if let Some(key) = ExprKey::new(pred, &schema)
                && conjuncts
                    .iter()
                    .any(|e| ExprKey::new(e, &schema).as_ref() == Some(&key))
            {
                return Enforced::Yes;
            }
            if let Some((target_slot, target_dom)) = ProvenDomain::from_predicate(pred, &schema) {
                let mut acc = ExactSlotDomain::default();
                let mut saw = false;
                for c in &conjuncts {
                    if let Some((c_slot, c_dom)) = ProvenDomain::from_predicate(c, &schema)
                        && c_slot == target_slot
                    {
                        if c_dom.is_subset_of(&target_dom) {
                            return Enforced::Yes;
                        }
                        acc.record_domain(c_dom);
                        saw = true;
                    }
                }
                if saw && acc.implies(&target_dom, None) == Some(true) {
                    return Enforced::Yes;
                }
            }
            Enforced::No
        }
        _ => Enforced::No,
    }
}

fn in_region(p: &LogicalPlan) -> bool {
    matches!(
        p,
        LogicalPlan::Filter { .. }
            | LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
                ..
            }
    )
}

fn is_boundary_node(p: &LogicalPlan) -> bool {
    matches!(
        p,
        LogicalPlan::Union { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::Project { .. }
            | LogicalPlan::Aggregate { .. }
    )
}

fn domain_contains_point(domain: &ProvenDomain, pt: &ScalarValue) -> bool {
    let before = DomainCut::Before(pt.clone());
    let after = DomainCut::After(pt.clone());
    domain
        .ranges()
        .binary_search_by(|r| {
            if r.end().cmp_cut(&before).is_le() {
                std::cmp::Ordering::Less
            } else if r.start().cmp_cut(&after).is_ge() {
                std::cmp::Ordering::Greater
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

fn widen_integer_cut(cut: &DomainCut, dst_dt: &DataType) -> Option<DomainCut> {
    match cut {
        DomainCut::Start => Some(DomainCut::Start),
        DomainCut::End => Some(DomainCut::End),
        DomainCut::Before(v) => Some(DomainCut::Before(
            ScalarValue::from_integer(v.as_integer()?, dst_dt).ok()?,
        )),
        DomainCut::After(v) => Some(DomainCut::After(
            ScalarValue::from_integer(v.as_integer()?, dst_dt).ok()?,
        )),
    }
}

fn widen_integer_domain(d: &ProvenDomain, dst_dt: &DataType) -> Option<ProvenDomain> {
    let mut ranges = Vec::with_capacity(d.ranges().len());
    for r in d.ranges() {
        let lo = widen_integer_cut(r.start(), dst_dt)?;
        let hi = widen_integer_cut(r.end(), dst_dt)?;
        ranges.push(ValueRange::new(lo, hi)?);
    }
    ValueDomain::try_from_parts(dst_dt.clone(), ranges, d.may_be_null(), false)
        .ok()
        .map(ProvenDomain::new)
}

impl ExactSlotDomain {
    const MAX_EXCLUDED_LAYERS: usize = 8;

    fn excluded_len(&self) -> usize {
        self.excluded_layers.iter().map(|s| s.len()).sum()
    }

    fn contains_excluded(&self, pt: &ScalarValue) -> bool {
        self.excluded_layers.iter().any(|s| s.contains(pt))
    }

    fn insert_excluded(&mut self, pt: ScalarValue) {
        if self.contains_excluded(&pt) {
            return;
        }
        if let Some(last) = self.excluded_layers.last_mut()
            && Rc::strong_count(last) == 1
        {
            Rc::make_mut(last).insert(pt);
            return;
        }
        if self.excluded_layers.len() < Self::MAX_EXCLUDED_LAYERS {
            let mut set = HashSet::new();
            set.insert(pt);
            self.excluded_layers.push(Rc::new(set));
        } else {
            self.overflow = true;
        }
    }

    fn cost(&self) -> usize {
        self.excluded_len() + self.base.as_ref().map_or(0, |b| b.ranges().len()) + 1
    }

    pub fn record_domain(&mut self, d: ProvenDomain) -> usize {
        if self.overflow {
            return 0;
        }
        let before = self.cost();
        let comp = d.complement();
        if !comp.ranges().is_empty() && comp.ranges().iter().all(|r| r.exact_point().is_some()) {
            for r in comp.ranges() {
                if let Some(pt) = r.exact_point() {
                    self.insert_excluded(pt.clone());
                    if self.overflow {
                        return 0;
                    }
                }
            }
            if !d.may_be_null() {
                self.excludes_null = true;
            }
            if !d.may_be_nan() {
                self.excludes_nan = true;
            }
            return self.cost().saturating_sub(before);
        }
        // This cache answers exact implication queries. A widened base
        // would lose evidence, so use the bounded fallback on overflow.
        if d.ranges().len() > MAX_DOMAIN_RANGES {
            self.overflow = true;
            return 0;
        }
        let merged = if let Some(old) = &self.base {
            if old.is_subset_of(&d) {
                return 0;
            }
            old.intersect(&d)
        } else {
            d
        };
        if merged.ranges().len() > MAX_DOMAIN_RANGES {
            self.overflow = true;
        } else {
            self.base = Some(Rc::new(merged));
        }
        self.cost().saturating_sub(before)
    }

    fn implies(
        &self,
        candidate: &ProvenDomain,
        props_domain: Option<&ProvenDomain>,
    ) -> Option<bool> {
        #[cfg(feature = "test-utils")]
        TEST_IMPLIES_CALLS.with(|c| c.set(c.get() + 1));
        if self.overflow {
            return None;
        }
        let dt = candidate.data_type();
        let comp = candidate.complement();
        let null_ok = candidate.may_be_null()
            || self.excludes_null
            || props_domain.is_some_and(|p| !p.may_be_null())
            || self.base.as_ref().is_some_and(|b| !b.may_be_null());
        let nan_ok = candidate.may_be_nan()
            || self.excludes_nan
            || props_domain.is_some_and(|p| !p.may_be_nan())
            || self.base.as_ref().is_some_and(|b| !b.may_be_nan());
        if !null_ok || !nan_ok {
            return Some(false);
        }
        if !comp.ranges().is_empty() && comp.ranges().iter().all(|r| r.exact_point().is_some()) {
            let all_excluded = comp.ranges().iter().all(|r| {
                r.exact_point().is_some_and(|pt| {
                    self.contains_excluded(pt)
                        || props_domain.is_some_and(|p| !domain_contains_point(p, pt))
                        || self
                            .base
                            .as_ref()
                            .is_some_and(|b| !domain_contains_point(b, pt))
                })
            });
            return Some(all_excluded);
        }
        let gap = match (self.base.as_deref(), props_domain) {
            (Some(b), Some(p)) => b.intersect(p).intersect(&comp),
            (Some(b), None) => b.intersect(&comp),
            (None, Some(p)) => p.intersect(&comp),
            (None, None) => comp,
        };
        let excluded_total = self.excluded_len();
        let ranges_ok = gap
            .ranges()
            .iter()
            .all(|r| r.all_discrete_points(dt, excluded_total, |pt| self.contains_excluded(pt)));
        Some(ranges_ok)
    }

    fn widen_integer(&self, dst_dt: &DataType) -> Option<Self> {
        #[cfg(feature = "test-utils")]
        TEST_WIDEN_CALLS.with(|c| c.set(c.get() + 1));
        let base = match self.base.as_deref() {
            Some(b) => Some(Rc::new(widen_integer_domain(b, dst_dt)?)),
            None => None,
        };
        let total = self.excluded_len();
        let excluded_layers = if total == 0 {
            Vec::new()
        } else {
            let mut widened = HashSet::with_capacity(total);
            for layer in &self.excluded_layers {
                for pt in layer.iter() {
                    widened.insert(ScalarValue::from_integer(pt.as_integer()?, dst_dt).ok()?);
                }
            }
            vec![Rc::new(widened)]
        };
        Some(Self {
            base,
            excluded_layers,
            excludes_null: self.excludes_null,
            excludes_nan: false,
            overflow: self.overflow,
        })
    }
}

impl ExactDomainMap {
    pub fn slot_entry(&self, slot: usize) -> Option<&Rc<ExactSlotDomain>> {
        self.slots.get(&(slot as isize - self.shift))
    }

    pub fn record(&mut self, slot: usize, d: ProvenDomain) {
        let key = slot as isize - self.shift;
        let entry = self.slots.entry(key).or_default();
        self.total_cost += Rc::make_mut(entry).record_domain(d);
    }

    fn collect_multi_domains(predicate: &Expr, schema: &Schema) -> Vec<(usize, ProvenDomain)> {
        let mut out = Vec::new();
        for term in split_conjunction(predicate.clone()) {
            if let Some((i, d)) = ProvenDomain::from_predicate(&term, schema)
                && d.ranges().len() > 1
            {
                out.push((i, d));
            }
        }
        out
    }

    fn absorb_disjoint(&mut self, other: Self, offset: usize) {
        if other.slots.is_empty() {
            return;
        }
        let other_shift = other.shift + offset as isize;
        let delta = other_shift - self.shift;
        self.total_cost += other.total_cost;
        for (k, entry) in other.slots {
            self.slots.insert(k + delta, entry);
        }
    }
}

#[derive(Clone)]
struct DeferredList<T> {
    shift: isize,
    items: Vec<(isize, T)>,
}

impl<T> Default for DeferredList<T> {
    fn default() -> Self {
        Self {
            shift: 0,
            items: Vec::new(),
        }
    }
}

impl<T> DeferredList<T> {
    fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    fn push(&mut self, slot: usize, item: T) {
        self.items.push((slot as isize - self.shift, item));
    }

    fn extend_unshifted(&mut self, iter: impl IntoIterator<Item = (usize, T)>) {
        for (slot, item) in iter {
            self.push(slot, item);
        }
    }

    fn merge_disjoint(mut left: Self, right: Self, lw: usize) -> Self {
        merge_shifted(
            &mut left.items,
            &mut left.shift,
            right.items,
            right.shift,
            lw,
            |(s, v), d| (s + d, v),
        );
        left
    }

    fn drain_resolved(&mut self) -> impl Iterator<Item = (usize, T)> + '_ {
        let shift = self.shift;
        self.shift = 0;
        self.items
            .drain(..)
            .map(move |(s, v)| ((s + shift) as usize, v))
    }
}

#[derive(Clone, Default)]
struct EnforcedFacts {
    has_any_filter: bool,
    opaque_single: Option<Rc<Vec<bool>>>,
    opaque_multi: Option<Rc<Vec<bool>>>,
    exact: Option<Rc<ExactDomainMap>>,
    // Accumulated while deferred inside a region so `Rc<ExactDomainMap>` cached in `PropArena`
    // is never deep-cloned before `arena.truncate(mark)` releases its references.
    deferred_bases: DeferredList<Rc<ExactDomainMap>>,
    pending: DeferredList<ProvenDomain>,
}

impl EnforcedFacts {
    fn flush(&mut self) {
        if self.deferred_bases.is_empty() && self.pending.is_empty() {
            return;
        }
        let mut bases: Vec<(usize, Rc<ExactDomainMap>)> =
            self.deferred_bases.drain_resolved().collect();
        if let Some(base) = self.exact.take() {
            bases.push((0, base));
        }
        let mut map = if bases.is_empty() {
            ExactDomainMap::default()
        } else {
            let best_idx = bases
                .iter()
                .enumerate()
                .max_by_key(|(_, (_, m))| m.total_cost)
                .map(|(i, _)| i)
                .unwrap_or(0);
            let (best_off, best_rc) = bases.swap_remove(best_idx);
            let mut primary = Rc::unwrap_or_clone(best_rc);
            primary.shift += best_off as isize;
            for (off, rc) in bases {
                primary.absorb_disjoint(Rc::unwrap_or_clone(rc), off);
            }
            primary
        };
        for (slot, d) in self.pending.drain_resolved() {
            map.record(slot, d);
        }
        self.exact = (!map.slots.is_empty()).then(|| Rc::new(map));
    }
}

/// Flat arena storing cached properties ONLY for boundary nodes (None for in-region Filter/Join
/// nodes) so deep chains neither retain duplicate copies nor recurse on drop.
struct PropEntry {
    props: Option<Rc<LogicalProperties>>,
    cte_scope: Option<Rc<ScopeLayer>>,
    variant_facts: Option<Rc<VariantFacts>>,
    enforced: EnforcedFacts,
    children: Vec<Option<usize>>,
}

#[derive(Default)]
struct PropArena {
    entries: Vec<PropEntry>,
}

impl PropArena {
    fn push(
        &mut self,
        props: Option<Rc<LogicalProperties>>,
        children: Vec<Option<usize>>,
    ) -> usize {
        self.push_full(props, None, None, EnforcedFacts::default(), children)
    }

    fn push_full(
        &mut self,
        props: Option<Rc<LogicalProperties>>,
        cte_scope: Option<Rc<ScopeLayer>>,
        variant_facts: Option<Rc<VariantFacts>>,
        enforced: EnforcedFacts,
        children: Vec<Option<usize>>,
    ) -> usize {
        let id = self.entries.len();
        self.entries.push(PropEntry {
            props,
            cte_scope,
            variant_facts,
            enforced,
            children,
        });
        id
    }

    fn truncate(&mut self, len: usize) {
        self.entries.truncate(len);
    }
}

#[derive(Clone, Copy)]
struct PropView<'a> {
    arena: &'a PropArena,
    node: Option<usize>,
}

impl<'a> PropView<'a> {
    fn root(arena: &'a PropArena, node: Option<usize>) -> Self {
        Self { arena, node }
    }

    fn empty(arena: &'a PropArena) -> Self {
        Self::root(arena, None)
    }

    fn entry(&self) -> Option<&'a PropEntry> {
        self.node.and_then(|id| self.arena.entries.get(id))
    }

    fn props(&self) -> Option<&'a LogicalProperties> {
        self.entry().and_then(|e| e.props.as_deref())
    }

    fn schema(&self) -> Option<&'a Schema> {
        self.props()?.schema.as_deref()
    }

    fn cte_scope(&self) -> Option<Rc<ScopeLayer>> {
        self.entry()
            .and_then(|e| e.cte_scope.as_ref().map(Rc::clone))
    }

    fn variant_facts(&self) -> Option<&'a VariantFacts> {
        self.entry().and_then(|e| e.variant_facts.as_deref())
    }

    fn slot_opaque_single(&self, slot: usize) -> Option<bool> {
        let entry = self.entry()?;
        entry.props.as_ref()?;
        Some(
            entry
                .enforced
                .opaque_single
                .as_deref()
                .and_then(|v| v.get(slot).copied())
                .unwrap_or(false),
        )
    }

    fn slot_opaque_multi(&self, slot: usize) -> Option<bool> {
        let entry = self.entry()?;
        entry.props.as_ref()?;
        Some(
            entry
                .enforced
                .opaque_multi
                .as_deref()
                .and_then(|v| v.get(slot).copied())
                .unwrap_or(false),
        )
    }

    fn exact_domains(&self) -> Option<&'a ExactDomainMap> {
        self.entry().and_then(|e| e.enforced.exact.as_deref())
    }

    fn child(&self, index: usize) -> Self {
        let child_node = self
            .entry()
            .and_then(|e| e.children.get(index).copied().flatten());
        Self {
            arena: self.arena,
            node: child_node,
        }
    }
}

struct PropagateOut {
    plan: Transformed<LogicalPlan>,
    safe: bool,
    props: LogicalProperties,
    schema: Arc<Schema>,
    cache_id: Option<usize>,
    variant_facts: VariantFacts,
    cte_scope: Option<Rc<ScopeLayer>>,
    enforced: EnforcedFacts,
    direct_consts: DirectConsts,
}

fn concat_opaque(
    lo: Option<Rc<Vec<bool>>>,
    ro: Option<Rc<Vec<bool>>>,
    lw: usize,
    rw: usize,
) -> Option<Rc<Vec<bool>>> {
    match (lo, ro) {
        (None, None) => None,
        (lo, ro) => {
            let mut out = vec![false; lw + rw];
            if let Some(lv) = lo {
                for (dst, &src) in out[..lw].iter_mut().zip(lv.iter()) {
                    *dst = src;
                }
            }
            if let Some(rv) = ro {
                for (dst, &src) in out[lw..].iter_mut().zip(rv.iter()) {
                    *dst = src;
                }
            }
            Some(Rc::new(out))
        }
    }
}

fn derive_enforced_state(
    plan: &LogicalPlan,
    child_states: Vec<EnforcedFacts>,
    child_schemas: &[Arc<Schema>],
    out_schema: &Schema,
    defer: bool,
) -> EnforcedFacts {
    match plan {
        LogicalPlan::Filter { predicate, .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            st.has_any_filter = true;
            st.pending
                .extend_unshifted(ExactDomainMap::collect_multi_domains(predicate, out_schema));
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            condition,
            ..
        } => {
            let mut iter = child_states.into_iter();
            let mut left = iter.next().unwrap_or_default();
            let mut right = iter.next().unwrap_or_default();
            let any_f = left.has_any_filter || right.has_any_filter || condition.is_some();
            let lw = child_schemas.first().map_or(0, |s| s.len());
            let rw = child_schemas.get(1).map_or(0, |s| s.len());
            let opaque_single = concat_opaque(left.opaque_single, right.opaque_single, lw, rw);
            let opaque_multi = concat_opaque(left.opaque_multi, right.opaque_multi, lw, rw);
            if let Some(lb) = left.exact.take() {
                left.deferred_bases.push(0, lb);
            }
            if let Some(rb) = right.exact.take() {
                right.deferred_bases.push(0, rb);
            }
            let deferred_bases =
                DeferredList::merge_disjoint(left.deferred_bases, right.deferred_bases, lw);
            let mut pending = DeferredList::merge_disjoint(left.pending, right.pending, lw);
            if let Some(c) = condition {
                pending.extend_unshifted(ExactDomainMap::collect_multi_domains(c, out_schema));
            }
            let mut st = EnforcedFacts {
                has_any_filter: any_f,
                opaque_single,
                opaque_multi,
                exact: None,
                deferred_bases,
                pending,
            };
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Sort { .. } | LogicalPlan::Limit { .. } | LogicalPlan::Window { .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            ..
        } if default_groups.is_empty()
            && grouping_sets.is_empty()
            && aggr_exprs.is_empty()
            && !group_exprs.is_empty()
            && group_exprs.len() == out_schema.len()
            && child_schemas.first().is_some_and(|src| {
                src.len() == out_schema.len()
                    && group_exprs.iter().zip(&out_schema.fields).enumerate().all(
                        |(i, (expr, of))| {
                            slot(expr, src) == Some(i) && src.field(i).data_type == of.data_type
                        },
                    )
            }) =>
        {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            if !defer {
                st.flush();
            }
            st
        }
        LogicalPlan::Project { exprs, .. } => {
            let mut st = child_states.into_iter().next().unwrap_or_default();
            if !st.has_any_filter {
                return EnforcedFacts::default();
            }
            st.flush();
            let src_schema = child_schemas.first().map(Arc::as_ref);
            let mut mapped_src = Vec::with_capacity(exprs.len());
            for (idx, expr) in exprs.iter().enumerate() {
                let inner = expr;
                let out_field = out_schema.fields.get(idx);
                let mapping = if matches!(inner, Expr::Column { .. })
                    && let Some(src) = src_schema.and_then(|s| slot(inner, s))
                    && let Some((sf, of)) =
                        src_schema.and_then(|s| s.fields.get(src)).zip(out_field)
                    && sf.data_type == of.data_type
                {
                    Some((src, false))
                } else if let Expr::Cast {
                    expr: cast_in,
                    data_type: cast_dt,
                } = inner
                    && let inner_col = &**cast_in
                    && matches!(inner_col, Expr::Column { .. })
                    && let Some(src) = src_schema.and_then(|s| slot(inner_col, s))
                    && let Some((sf, of)) =
                        src_schema.and_then(|s| s.fields.get(src)).zip(out_field)
                    && *cast_dt == of.data_type
                    && sf.data_type.is_integer()
                    && of.data_type.is_integer()
                    && sf.data_type.widens_to(&of.data_type)
                {
                    Some((src, true))
                } else {
                    None
                };
                mapped_src.push(mapping);
            }
            let old_map = st.exact.as_deref();
            let mut widened_cache =
                HashMap::<(usize, DataType), Option<Rc<ExactSlotDomain>>>::new();
            let mut new_slots = HashMap::<isize, Rc<ExactSlotDomain>>::new();
            let mut new_cost = 0usize;
            let mut out_single = Vec::with_capacity(exprs.len());
            let mut out_multi = Vec::with_capacity(exprs.len());
            let mut any_opaque_single = false;
            let mut any_opaque_multi = false;
            for (idx, mapping) in mapped_src.into_iter().enumerate() {
                let (is_single, is_multi) = if let Some((src, is_widen)) = mapping {
                    let s_op = is_widen
                        || st
                            .opaque_single
                            .as_deref()
                            .and_then(|v| v.get(src).copied())
                            .unwrap_or(false);
                    let src_m_op = st
                        .opaque_multi
                        .as_deref()
                        .and_then(|v| v.get(src).copied())
                        .unwrap_or(false);
                    let m_op = is_widen || src_m_op;
                    if let Some(old) = old_map
                        && let Some(dom) = old.slots.get(&(src as isize - old.shift))
                    {
                        if is_widen {
                            let dst_dt = out_schema.field(idx).data_type.clone();
                            let widened = widened_cache
                                .entry((Rc::as_ptr(dom) as usize, dst_dt.clone()))
                                .or_insert_with(|| dom.widen_integer(&dst_dt).map(Rc::new))
                                .clone();
                            if let Some(w) = widened {
                                new_cost = new_cost.saturating_add(w.cost());
                                new_slots.insert(idx as isize, w);
                            }
                        } else {
                            new_cost = new_cost.saturating_add(dom.cost());
                            new_slots.insert(idx as isize, Rc::clone(dom));
                        }
                    }
                    (s_op, m_op)
                } else {
                    (true, true)
                };
                any_opaque_single |= is_single;
                any_opaque_multi |= is_multi;
                out_single.push(is_single);
                out_multi.push(is_multi);
            }
            let exact = (!new_slots.is_empty()).then(|| {
                Rc::new(ExactDomainMap {
                    shift: 0,
                    total_cost: new_cost,
                    slots: new_slots,
                })
            });
            EnforcedFacts {
                has_any_filter: true,
                opaque_single: any_opaque_single.then(|| Rc::new(out_single)),
                opaque_multi: any_opaque_multi.then(|| Rc::new(out_multi)),
                exact,
                deferred_bases: DeferredList::default(),
                pending: DeferredList::default(),
            }
        }
        LogicalPlan::Aggregate { .. } | LogicalPlan::Union { .. } => {
            let any_f = child_states.iter().any(|s| s.has_any_filter);
            let all_opaque = any_f.then(|| Rc::new(vec![true; out_schema.len()]));
            EnforcedFacts {
                has_any_filter: any_f,
                opaque_single: all_opaque.clone(),
                opaque_multi: all_opaque,
                exact: None,
                deferred_bases: DeferredList::default(),
                pending: DeferredList::default(),
            }
        }
        _ => EnforcedFacts::default(),
    }
}

#[derive(Clone, Copy)]
struct PropagateFlags {
    defer: bool,
    keep_cache: bool,
    allow_ineq: bool,
    need_region_facts: bool,
    need_props: bool,
}

struct RewriteCtx<'a> {
    scope: &'a mut Scope,
    scope_layer: Option<&'a ScopeLayer>,
    safe: bool,
    allow_ineq: bool,
    inputs: &'a [bool],
    props: Option<&'a LogicalProperties>,
    child_props: &'a mut [LogicalProperties],
    view: PropView<'a>,
}

fn derive_rewritten_props(
    rewritten: &LogicalPlan,
    orig_props: LogicalProperties,
    orig_schema: &Schema,
    scope: &mut Scope,
) -> LogicalProperties {
    match rewritten {
        LogicalPlan::Values { rows, .. } if rows.is_empty() => {
            LogicalProperties::from_children(rewritten, vec![])
        }
        LogicalPlan::Filter { .. } => LogicalProperties::from_children_with_schemas(
            rewritten,
            vec![orig_props],
            &[orig_schema],
        ),
        _ => LogicalProperties::in_scope_mut(rewritten, scope),
    }
}

fn derive_post_rewrite_enforced(
    rewritten: &LogicalPlan,
    transformed: bool,
    child_enforced: Vec<EnforcedFacts>,
    child_schemas: &[Arc<Schema>],
    node_schema: &Arc<Schema>,
    defer: bool,
) -> EnforcedFacts {
    if transformed {
        if let LogicalPlan::Filter { input, .. } = rewritten {
            let base =
                derive_enforced_state(input, child_enforced, child_schemas, node_schema, defer);
            derive_enforced_state(
                rewritten,
                vec![base],
                std::slice::from_ref(node_schema),
                node_schema,
                defer,
            )
        } else {
            EnforcedFacts::default()
        }
    } else {
        derive_enforced_state(rewritten, child_enforced, child_schemas, node_schema, defer)
    }
}

#[stacksafe::stacksafe]
#[expect(
    clippy::too_many_arguments,
    reason = "Threads CTE scopes, region flags, PropArena, and optional PlanMemo"
)]
fn propagate(
    mut plan: LogicalPlan,
    scope: &mut Scope,
    scope_layer: Option<&Rc<ScopeLayer>>,
    flags: PropagateFlags,
    analysis: &CteBlockAnalysis,
    arena: &mut PropArena,
    mut memo: Option<&mut PlanMemo>,
    orig_id: Option<PlanId>,
    scope_id: ScopeId,
    env: &CteEnv<'_>,
    rewrite: &mut impl FnMut(
        LogicalPlan,
        RewriteCtx<'_>,
    ) -> Result<Transformed<LogicalPlan>, goose_ir::IrError>,
) -> Result<PropagateOut, goose_ir::IrError> {
    if flags.allow_ineq
        && !flags.defer
        && !flags.keep_cache
        && !flags.need_region_facts
        && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
        && m.is_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV)
        && let Some(safe) = m.get_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV)
    {
        let (props, schema) = if flags.need_props {
            let mut props = (*m.properties_with_env(&plan, id, scope_id, env)).clone();
            if matches!(&plan, LogicalPlan::WithCtes { .. }) {
                props.infallible &= safe;
            }
            let schema = props.schema.clone().unwrap_or_else(|| m.schema_of(id));
            (props, schema)
        } else {
            (LogicalProperties::default(), m.schema_of(id))
        };
        return Ok(PropagateOut {
            plan: Transformed::no(plan),
            safe,
            props,
            schema,
            cache_id: None,
            variant_facts: VariantFacts::default(),
            cte_scope: None,
            enforced: EnforcedFacts::default(),
            direct_consts: DirectConsts::new(),
        });
    }
    if let LogicalPlan::TableScan(spec) = &plan {
        let self_needs_region = flags.need_region_facts || flags.keep_cache;
        let self_needs_props = flags.need_props || flags.keep_cache;
        let safe = spec.filters.is_empty() || node_is_infallible_with_schemas(&plan, scope, &[]);
        let (node_props, node_schema) = if !self_needs_props {
            let schema = orig_id
                .and_then(|id| memo.as_deref().map(|m| m.schema_of(id)))
                .unwrap_or_else(|| Arc::new(plan.schema()));
            (LogicalProperties::default(), schema)
        } else {
            let props = if let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                && let Some(cached) = m.cached_properties(id, scope_id)
            {
                (*cached).clone()
            } else {
                let out_schema = orig_id.and_then(|id| memo.as_deref().map(|m| m.schema_of(id)));
                let derived =
                    derive_node_props_with_output_schema(&plan, scope, Vec::new(), &[], out_schema);
                if let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                    && !m.features_of(id).intersects(
                        PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
                    )
                {
                    m.cache_properties_if_absent(id, scope_id, &derived);
                }
                derived
            };
            let schema = props.schema.clone().expect("derived schema");
            (props, schema)
        };
        let enforced = if self_needs_region && !spec.filters.is_empty() {
            derive_enforced_state(&plan, Vec::new(), &[], &node_schema, false)
        } else {
            EnforcedFacts::default()
        };
        let direct_consts = if !flags.allow_ineq && !spec.filters.is_empty() {
            derive_direct_if_needed(&plan, Vec::new(), false)
        } else {
            DirectConsts::new()
        };
        let variant_facts = if self_needs_region && !spec.filters.is_empty() {
            derive_variant_facts(&plan, Vec::new(), &[])
        } else {
            VariantFacts::default()
        };
        if flags.allow_ineq
            && let (Some(id), Some(m)) = (orig_id, memo)
        {
            m.set_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV, safe);
            m.mark_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV);
        }
        return Ok(PropagateOut {
            plan: Transformed::no(plan),
            safe,
            props: node_props,
            schema: node_schema,
            cache_id: None,
            variant_facts,
            cte_scope: None,
            enforced,
            direct_consts,
        });
    }
    let mark = arena.entries.len();
    if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
        let orig_child_ids =
            orig_id.and_then(|id| memo.as_deref().map(|m| m.child_ids_of(id).to_vec()));
        let with_ptr = ctes.as_ptr() as usize;
        let layer_map = Rc::new(std::cell::RefCell::new(ScopeLog::with_capacity(ctes.len())));
        let mut step = 0usize;
        let mut undo = Vec::with_capacity(ctes.len());
        let outcome = (|| -> Result<_, goose_ir::IrError> {
            let mut changed = false;
            let mut safe = true;
            let num_ctes = ctes.len();
            let mut cur_scope_id = scope_id;
            let mut env_defs: Vec<(u64, PlanId, ScopeId, &LogicalPlan)> =
                Vec::with_capacity(num_ctes);
            for (idx, def) in ctes.iter_mut().enumerate() {
                let prev = scope.remove(&def.id);
                undo.push((def.id, prev));
                let cur_layer = if idx == 0 && scope_layer.is_none() {
                    None
                } else {
                    layer_map
                        .borrow_mut()
                        .entry(def.id)
                        .or_default()
                        .push((step, None));
                    step += 1;
                    Some(Rc::new(ScopeLayer {
                        parent: scope_layer.map(Rc::clone),
                        map: Rc::clone(&layer_map),
                        limit: step,
                        def_count: idx,
                    }))
                };
                let cte_ineq = flags.allow_ineq && !analysis.is_blocked(with_ptr, def.id);
                let def_scope_id = memo
                    .as_deref_mut()
                    .map_or(ScopeId::EMPTY, |m| m.mask_scope(cur_scope_id, def.id));
                let def_orig_id = orig_child_ids.as_ref().map(|ids| ids[idx]);
                let def_flags = PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: cte_ineq,
                    need_region_facts: false,
                    need_props: true,
                };
                let out = if env_defs.is_empty() {
                    propagate(
                        def.plan.take(),
                        scope,
                        cur_layer.as_ref(),
                        def_flags,
                        analysis,
                        arena,
                        memo.as_deref_mut(),
                        def_orig_id,
                        def_scope_id,
                        env,
                        rewrite,
                    )?
                } else {
                    let def_env = CteEnv::push_defs(env, env_defs.clone());
                    propagate(
                        def.plan.take(),
                        scope,
                        cur_layer.as_ref(),
                        def_flags,
                        analysis,
                        arena,
                        memo.as_deref_mut(),
                        def_orig_id,
                        def_scope_id,
                        &def_env,
                        rewrite,
                    )?
                };
                safe &= out.safe;
                def.plan = out.plan.data;
                changed |= out.plan.transformed;
                if let Some(m) = memo.as_deref_mut() {
                    let def_new_id = if !out.plan.transformed
                        && let Some(id0) = def_orig_id
                    {
                        id0
                    } else {
                        m.intern(&def.plan)
                    };
                    cur_scope_id = m.extend_scope(cur_scope_id, def.id, def_new_id, def_scope_id);
                    env_defs.push((def.id, def_new_id, def_scope_id, &def.plan));
                }
                let mut def_props = out.props;
                def_props.infallible |= out.safe;
                layer_map
                    .borrow_mut()
                    .entry(def.id)
                    .or_default()
                    .push((step, Some(Rc::new(def_props.clone()))));
                step += 1;
                scope.insert(def.id, def_props);
            }
            let layer = Rc::new(ScopeLayer {
                parent: scope_layer.map(Rc::clone),
                map: Rc::clone(&layer_map),
                limit: step,
                def_count: num_ctes,
            });
            let body_orig_id = orig_child_ids.as_ref().map(|ids| ids[num_ctes]);
            let body_env = if env_defs.is_empty() {
                None
            } else {
                Some(CteEnv::push_defs(env, env_defs))
            };
            let body_out = propagate(
                body.take(),
                scope,
                Some(&layer),
                PropagateFlags {
                    defer: false,
                    keep_cache: false,
                    allow_ineq: flags.allow_ineq,
                    need_region_facts: flags.need_region_facts || flags.keep_cache,
                    need_props: flags.need_props || flags.keep_cache,
                },
                analysis,
                arena,
                memo.as_deref_mut(),
                body_orig_id,
                cur_scope_id,
                body_env.as_ref().unwrap_or(env),
                rewrite,
            )?;
            **body = body_out.plan.data;
            let mut body_props = body_out.props;
            body_props.infallible &= safe;
            let cte_scope =
                (flags.need_region_facts || flags.keep_cache).then(|| Rc::clone(&layer));
            let body_schema = body_out.schema;
            let body_enforced = body_out.enforced;
            arena.truncate(mark);
            let cache_id = flags.keep_cache.then(|| {
                arena.push_full(
                    Some(Rc::new(body_props.clone())),
                    cte_scope.clone(),
                    None,
                    body_enforced.clone(),
                    Vec::new(),
                )
            });
            Ok((
                changed || body_out.plan.transformed,
                safe && body_out.safe,
                body_props,
                body_schema,
                cache_id,
                cte_scope,
                body_enforced,
                body_out.direct_consts,
            ))
        })();
        restore_scope(scope, undo);
        let (transformed, safe, props, schema, cache_id, cte_scope, enforced, direct_consts) =
            outcome?;
        if !transformed
            && flags.allow_ineq
            && let (Some(id), Some(m)) = (orig_id, memo)
        {
            m.set_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV, safe);
            m.mark_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV);
        }
        return Ok(PropagateOut {
            plan: Transformed {
                data: plan,
                transformed,
            },
            safe,
            props,
            schema,
            cache_id,
            variant_facts: VariantFacts::default(),
            cte_scope,
            enforced,
            direct_consts,
        });
    }
    // Evaluate the non-preserved side of outer/semi/anti/ASOF joins first so its bottom-up
    // infallibility and LogicalProperties feed `propagate_key_bounds` in O(N) total time.
    enum NonInnerJoinOrder {
        RightFirst,
        LeftFirst,
        FullPreCheck,
    }
    let non_inner_order = match &plan {
        LogicalPlan::Join {
            kind:
                goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti)
                | goose_ir::JoinKind::Asof(_),
            ..
        } => Some(NonInnerJoinOrder::RightFirst),
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Right),
            ..
        } => Some(NonInnerJoinOrder::LeftFirst),
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Full),
            ..
        } => Some(NonInnerJoinOrder::FullPreCheck),
        _ => None,
    };
    if let Some(order) = non_inner_order
        && let LogicalPlan::Join { left, right, .. } = &mut plan
    {
        let orig_child_ids =
            orig_id.and_then(|id| memo.as_deref().map(|m| m.child_ids_of(id).to_vec()));
        let left_orig = orig_child_ids.as_ref().map(|ids| ids[0]);
        let right_orig = orig_child_ids.as_ref().map(|ids| ids[1]);
        let child_flags = |allow_ineq| PropagateFlags {
            defer: false,
            keep_cache: false,
            allow_ineq,
            need_region_facts: false,
            need_props: true,
        };
        let (l_out, r_out, run_rewrite) = match order {
            NonInnerJoinOrder::RightFirst => {
                let r_out = propagate(
                    right.take(),
                    scope,
                    scope_layer,
                    child_flags(flags.allow_ineq),
                    analysis,
                    arena,
                    memo.as_deref_mut(),
                    right_orig,
                    scope_id,
                    env,
                    rewrite,
                )?;
                let l_out = propagate(
                    left.take(),
                    scope,
                    scope_layer,
                    child_flags(flags.allow_ineq && r_out.safe),
                    analysis,
                    arena,
                    memo.as_deref_mut(),
                    left_orig,
                    scope_id,
                    env,
                    rewrite,
                )?;
                (l_out, r_out, true)
            }
            NonInnerJoinOrder::LeftFirst => {
                let l_out = propagate(
                    left.take(),
                    scope,
                    scope_layer,
                    child_flags(flags.allow_ineq),
                    analysis,
                    arena,
                    memo.as_deref_mut(),
                    left_orig,
                    scope_id,
                    env,
                    rewrite,
                )?;
                let r_out = propagate(
                    right.take(),
                    scope,
                    scope_layer,
                    child_flags(flags.allow_ineq && l_out.safe),
                    analysis,
                    arena,
                    memo.as_deref_mut(),
                    right_orig,
                    scope_id,
                    env,
                    rewrite,
                )?;
                (l_out, r_out, true)
            }
            NonInnerJoinOrder::FullPreCheck => {
                let l_safe_pre = if !flags.allow_ineq {
                    false
                } else if let (Some(lid), Some(m)) = (left_orig, memo.as_deref_mut()) {
                    plan_is_infallible_memo(left, lid, scope_id, env, m)
                } else {
                    analysis.is_box_safe(left)
                };
                let r_safe_pre = if !flags.allow_ineq {
                    false
                } else if let (Some(rid), Some(m)) = (right_orig, memo.as_deref_mut()) {
                    plan_is_infallible_memo(right, rid, scope_id, env, m)
                } else {
                    analysis.is_box_safe(right)
                };
                let l_out = propagate(
                    left.take(),
                    scope,
                    scope_layer,
                    child_flags(flags.allow_ineq && r_safe_pre),
                    analysis,
                    arena,
                    memo.as_deref_mut(),
                    left_orig,
                    scope_id,
                    env,
                    rewrite,
                )?;
                let r_out = propagate(
                    right.take(),
                    scope,
                    scope_layer,
                    child_flags(flags.allow_ineq && l_safe_pre),
                    analysis,
                    arena,
                    memo.as_deref_mut(),
                    right_orig,
                    scope_id,
                    env,
                    rewrite,
                )?;
                (l_out, r_out, false)
            }
        };
        **left = l_out.plan.data;
        **right = r_out.plan.data;
        let safe = l_out.safe
            && r_out.safe
            && node_is_infallible_with_schemas(
                &plan,
                scope,
                &[Arc::clone(&l_out.schema), Arc::clone(&r_out.schema)],
            );
        let mut child_props = vec![l_out.props, r_out.props];
        let mut result = if run_rewrite {
            rewrite(
                plan,
                RewriteCtx {
                    scope,
                    scope_layer: scope_layer.map(Rc::as_ref),
                    safe,
                    allow_ineq: flags.allow_ineq,
                    inputs: &[l_out.safe, r_out.safe],
                    props: None,
                    child_props: &mut child_props,
                    view: PropView::empty(arena),
                },
            )?
        } else {
            Transformed::no(plan)
        };
        if drop_redundant_const_join_keys(
            &mut result.data,
            &l_out.schema,
            &r_out.schema,
            &child_props[0].constants,
            &child_props[1].constants,
        ) {
            result.transformed = true;
        }
        result.transformed |= l_out.plan.transformed || r_out.plan.transformed;
        let (props, schema) = if !flags.need_props && !flags.keep_cache {
            let schema = if !result.transformed
                && let (Some(id), Some(m)) = (orig_id, memo.as_deref())
            {
                m.schema_of(id)
            } else {
                Arc::new(result.data.schema())
            };
            (LogicalProperties::default(), schema)
        } else {
            let props = if !result.transformed
                && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                && let Some(cached) = m.cached_properties(id, scope_id)
            {
                (*cached).clone()
            } else {
                let out_schema = (!result.transformed)
                    .then(|| orig_id.and_then(|id| memo.as_deref().map(|m| m.schema_of(id))))
                    .flatten();
                let derived = match out_schema {
                    Some(s) => LogicalProperties::from_children_with_output_schema(
                        &result.data,
                        child_props,
                        &[&l_out.schema, &r_out.schema],
                        s,
                    ),
                    None => LogicalProperties::from_children_with_schemas(
                        &result.data,
                        child_props,
                        &[&l_out.schema, &r_out.schema],
                    ),
                };
                if !result.transformed
                    && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                    && !m.features_of(id).intersects(
                        PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
                    )
                {
                    m.cache_properties_if_absent(id, scope_id, &derived);
                }
                derived
            };
            let schema = props.schema.clone().expect("derived schema");
            (props, schema)
        };
        let direct_consts = derive_direct_if_needed(
            &result.data,
            vec![l_out.direct_consts, r_out.direct_consts],
            flags.allow_ineq,
        );
        arena.truncate(mark);
        if !result.transformed
            && flags.allow_ineq
            && let (Some(id), Some(m)) = (orig_id, memo)
        {
            m.set_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV, safe);
            m.mark_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV);
        }
        return Ok(PropagateOut {
            plan: result,
            safe,
            props,
            schema,
            cache_id: None,
            variant_facts: VariantFacts::default(),
            cte_scope: None,
            enforced: EnforcedFacts::default(),
            direct_consts,
        });
    }
    // Collect facts once per connected region, not once for every join prefix.
    let region = in_region(&plan);
    let child_keep_cache = region;
    let self_needs_region = flags.need_region_facts || flags.keep_cache;
    let child_need_region = region
        || (self_needs_region
            && matches!(
                &plan,
                LogicalPlan::Project { .. }
                    | LogicalPlan::Sort { .. }
                    | LogicalPlan::Limit { .. }
                    | LogicalPlan::Window { .. }
                    | LogicalPlan::Aggregate { .. }
                    | LogicalPlan::Union { .. }
                    | LogicalPlan::WithCtes { .. }
            ));
    let self_needs_props = flags.need_props || flags.keep_cache;
    let child_need_props = region
        || self_needs_props
        || matches!(
            &plan,
            LogicalPlan::Union { .. } | LogicalPlan::Project { .. } | LogicalPlan::Aggregate { .. }
        );
    let mut orig_child_buf: [Option<PlanId>; 2] = [None; 2];
    let mut orig_child_vec: Vec<PlanId> = Vec::new();
    let orig_child_len = if let (Some(id), Some(m)) = (orig_id, memo.as_deref()) {
        let slice = m.child_ids_of(id);
        if slice.len() <= 2 {
            for (dst, &src) in orig_child_buf.iter_mut().zip(slice) {
                *dst = Some(src);
            }
        } else {
            orig_child_vec.extend_from_slice(slice);
        }
        slice.len()
    } else {
        0
    };
    let is_union = matches!(&plan, LogicalPlan::Union { .. });
    let collect_region_children = self_needs_region || is_union;
    let collect_direct_children = !flags.allow_ineq
        || is_union
        || matches!(
            &plan,
            LogicalPlan::Project { .. } | LogicalPlan::Aggregate { .. }
        );
    let mut inputs = Vec::new();
    let mut child_props = Vec::new();
    let mut child_schemas = Vec::new();
    let mut child_ids = Vec::new();
    let mut child_variants = Vec::new();
    let mut child_scopes = Vec::new();
    let mut child_enforced = Vec::new();
    let mut child_directs = Vec::new();
    let mut child_idx = 0usize;
    let mut children = goose_ir::map_plan_children(plan, |p| {
        let cid = if child_idx < orig_child_len {
            if orig_child_len <= 2 {
                orig_child_buf[child_idx]
            } else {
                Some(orig_child_vec[child_idx])
            }
        } else {
            None
        };
        child_idx += 1;
        let out = propagate(
            p,
            scope,
            scope_layer,
            PropagateFlags {
                defer: region,
                keep_cache: child_keep_cache,
                allow_ineq: flags.allow_ineq,
                need_region_facts: child_need_region,
                need_props: child_need_props,
            },
            analysis,
            arena,
            memo.as_deref_mut(),
            cid,
            scope_id,
            env,
            rewrite,
        )?;
        inputs.push(out.safe);
        child_props.push(out.props);
        child_schemas.push(out.schema);
        child_ids.push(out.cache_id);
        if collect_region_children {
            child_variants.push(out.variant_facts);
            child_scopes.push(out.cte_scope);
            child_enforced.push(out.enforced);
        }
        if collect_direct_children {
            child_directs.push(out.direct_consts);
        }
        Ok(out.plan)
    })?;
    let forwarded_scope = if self_needs_region {
        match &children.data {
            LogicalPlan::Project { .. }
            | LogicalPlan::Sort { .. }
            | LogicalPlan::Limit { .. }
            | LogicalPlan::Window { .. }
            | LogicalPlan::Aggregate { .. }
            | LogicalPlan::Filter { .. } => {
                child_scopes.first().and_then(|s| s.as_ref().map(Rc::clone))
            }
            _ => None,
        }
    } else {
        None
    };
    let safe = inputs.iter().all(|&s| s)
        && (node_is_infallible_with_schemas(&children.data, scope, &child_schemas)
            || (flags.allow_ineq
                && matches!(
                    &children.data,
                    LogicalPlan::Project { exprs, .. }
                        if child_props.first().is_some_and(|p| {
                            super::predicate_pushdown::project_siblings_infallible(
                                exprs,
                                &child_schemas[0],
                                p,
                            )
                        })
                )));
    if region && safe && flags.defer {
        if matches!(children.data, LogicalPlan::Join { .. })
            && drop_redundant_const_join_keys(
                &mut children.data,
                &child_schemas[0],
                &child_schemas[1],
                &child_props[0].constants,
                &child_props[1].constants,
            )
        {
            children.transformed = true;
        }
        let node_props = if !children.transformed
            && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
            && let Some(cached) = m.cached_properties(id, scope_id)
        {
            (*cached).clone()
        } else {
            let out_schema = (!children.transformed)
                .then(|| orig_id.and_then(|id| memo.as_deref().map(|m| m.schema_of(id))))
                .flatten();
            let derived = derive_node_props_with_output_schema(
                &children.data,
                scope,
                child_props,
                &child_schemas,
                out_schema,
            );
            if !children.transformed
                && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                && !m
                    .features_of(id)
                    .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
            {
                m.cache_properties_if_absent(id, scope_id, &derived);
            }
            derived
        };
        let node_schema = node_props.schema.clone().expect("derived schema");
        let enforced = if self_needs_region {
            derive_enforced_state(
                &children.data,
                child_enforced,
                &child_schemas,
                &node_schema,
                true,
            )
        } else {
            EnforcedFacts::default()
        };
        let variant_facts = if self_needs_region {
            derive_variant_facts(&children.data, child_variants, &child_schemas)
        } else {
            VariantFacts::default()
        };
        let direct_consts =
            derive_direct_if_needed(&children.data, child_directs, flags.allow_ineq);
        let id = arena.push(None, child_ids);
        return Ok(PropagateOut {
            plan: children,
            safe: true,
            props: node_props,
            schema: node_schema,
            cache_id: Some(id),
            variant_facts,
            cte_scope: forwarded_scope,
            enforced,
            direct_consts,
        });
    }
    if region && !safe {
        // Finish safe child regions before considering a fallible filter.
        let first_child_safe = inputs.first().copied().unwrap_or(false);
        let mut flags_iter = inputs.into_iter();
        let mut cprops_iter = child_props.into_iter();
        let mut cschemas_iter = child_schemas.iter();
        let mut cids_iter = child_ids.into_iter();
        let mut cenforced_iter = child_enforced.into_iter();
        let mut cdirects_iter = child_directs.into_iter();
        let mut next_props = Vec::new();
        let mut next_ids = Vec::new();
        let mut next_enforced = Vec::new();
        let mut next_directs = Vec::new();
        let mut result = goose_ir::map_plan_children(children.data, |p| {
            let child_safe = flags_iter.next() == Some(true);
            let cprop = cprops_iter.next().unwrap_or_default();
            let cschema = cschemas_iter.next().expect("child schema");
            let cid = cids_iter.next().flatten();
            let cenforced = cenforced_iter.next().unwrap_or_default();
            let cdirect = cdirects_iter.next().unwrap_or_default();
            if child_safe && in_region(&p) {
                let res = rewrite(
                    p,
                    RewriteCtx {
                        scope,
                        scope_layer: scope_layer.map(Rc::as_ref),
                        safe: true,
                        allow_ineq: flags.allow_ineq,
                        inputs: &[true],
                        props: Some(&cprop),
                        child_props: &mut [],
                        view: PropView::root(arena, cid),
                    },
                )?;
                if res.transformed {
                    next_props.push(derive_rewritten_props(&res.data, cprop, cschema, scope));
                    next_ids.push(None);
                    next_enforced.push(if self_needs_region {
                        derive_enforced_state(
                            &res.data,
                            vec![cenforced],
                            std::slice::from_ref(cschema),
                            cschema,
                            true,
                        )
                    } else {
                        EnforcedFacts::default()
                    });
                    next_directs.push(derive_direct_if_needed(
                        &res.data,
                        vec![cdirect],
                        flags.allow_ineq,
                    ));
                } else {
                    next_props.push(cprop);
                    next_ids.push(cid);
                    next_enforced.push(cenforced);
                    next_directs.push(cdirect);
                }
                Ok(res)
            } else {
                next_props.push(cprop);
                next_ids.push(cid);
                next_enforced.push(cenforced);
                next_directs.push(cdirect);
                Ok(Transformed::no(p))
            }
        })?;
        result.transformed |= children.transformed;
        if matches!(result.data, LogicalPlan::Join { .. }) {
            if drop_redundant_const_join_keys(
                &mut result.data,
                &child_schemas[0],
                &child_schemas[1],
                &next_props[0].constants,
                &next_props[1].constants,
            ) {
                result.transformed = true;
            }
            let updated_props = if !result.transformed
                && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                && let Some(cached) = m.cached_properties(id, scope_id)
            {
                (*cached).clone()
            } else {
                let out_schema = (!result.transformed)
                    .then(|| orig_id.and_then(|id| memo.as_deref().map(|m| m.schema_of(id))))
                    .flatten();
                let derived = derive_node_props_with_output_schema(
                    &result.data,
                    scope,
                    next_props,
                    &child_schemas,
                    out_schema,
                );
                if !result.transformed
                    && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                    && !m.features_of(id).intersects(
                        PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER),
                    )
                {
                    m.cache_properties_if_absent(id, scope_id, &derived);
                }
                derived
            };
            let node_schema = updated_props.schema.clone().expect("derived schema");
            arena.truncate(mark);
            let enforced = if self_needs_region {
                derive_enforced_state(
                    &result.data,
                    next_enforced,
                    &child_schemas,
                    &node_schema,
                    false,
                )
            } else {
                EnforcedFacts::default()
            };
            let direct_consts =
                derive_direct_if_needed(&result.data, next_directs, flags.allow_ineq);
            if !result.transformed
                && flags.allow_ineq
                && !flags.defer
                && let (Some(id), Some(m)) = (orig_id, memo)
            {
                m.set_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV, false);
                m.mark_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV);
            }
            return Ok(PropagateOut {
                plan: result,
                safe: false,
                props: updated_props,
                schema: node_schema,
                cache_id: None,
                variant_facts: VariantFacts::default(),
                cte_scope: None,
                enforced,
                direct_consts,
            });
        }
        let updated_props = if !result.transformed
            && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
            && let Some(cached) = m.cached_properties(id, scope_id)
        {
            (*cached).clone()
        } else {
            let out_schema = (!result.transformed)
                .then(|| orig_id.and_then(|id| memo.as_deref().map(|m| m.schema_of(id))))
                .flatten();
            let derived = derive_node_props_with_output_schema(
                &result.data,
                scope,
                next_props,
                &child_schemas,
                out_schema,
            );
            if !result.transformed
                && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                && !m
                    .features_of(id)
                    .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
            {
                m.cache_properties_if_absent(id, scope_id, &derived);
            }
            derived
        };
        let node_schema = updated_props.schema.clone().expect("derived schema");
        let node_id = arena.push(None, next_ids);
        let mut filter = rewrite(
            result.data,
            RewriteCtx {
                scope,
                scope_layer: scope_layer.map(Rc::as_ref),
                safe: false,
                allow_ineq: flags.allow_ineq,
                inputs: &[first_child_safe],
                props: Some(&updated_props),
                child_props: &mut [],
                view: PropView::root(arena, Some(node_id)),
            },
        )?;
        let filter_transformed = filter.transformed;
        let final_props = if filter_transformed {
            derive_rewritten_props(&filter.data, updated_props, &node_schema, scope)
        } else {
            updated_props
        };
        filter.transformed |= result.transformed;
        arena.truncate(mark);
        let final_enforced = if self_needs_region {
            derive_post_rewrite_enforced(
                &filter.data,
                filter_transformed,
                next_enforced,
                &child_schemas,
                &node_schema,
                false,
            )
        } else {
            EnforcedFacts::default()
        };
        let direct_consts = derive_post_rewrite_direct(
            &filter.data,
            filter_transformed,
            next_directs,
            flags.allow_ineq,
        );
        if !filter.transformed
            && flags.allow_ineq
            && !flags.defer
            && let (Some(id), Some(m)) = (orig_id, memo)
        {
            m.set_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV, false);
            m.mark_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV);
        }
        return Ok(PropagateOut {
            plan: filter,
            safe: false,
            props: final_props,
            schema: node_schema,
            cache_id: None,
            variant_facts: VariantFacts::default(),
            cte_scope: forwarded_scope,
            enforced: final_enforced,
            direct_consts,
        });
    }
    if region {
        let join_consts = (matches!(children.data, LogicalPlan::Join { .. })
            && !(child_props[0].constants.is_empty() && child_props[1].constants.is_empty()))
        .then(|| {
            (
                child_props[0].constants.clone(),
                child_props[1].constants.clone(),
            )
        });
        let node_props = if !children.transformed
            && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
            && let Some(cached) = m.cached_properties(id, scope_id)
        {
            (*cached).clone()
        } else {
            let out_schema = (!children.transformed)
                .then(|| orig_id.and_then(|id| memo.as_deref().map(|m| m.schema_of(id))))
                .flatten();
            let derived = derive_node_props_with_output_schema(
                &children.data,
                scope,
                child_props,
                &child_schemas,
                out_schema,
            );
            if !children.transformed
                && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                && !m
                    .features_of(id)
                    .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
            {
                m.cache_properties_if_absent(id, scope_id, &derived);
            }
            derived
        };
        let node_schema = node_props.schema.clone().expect("derived schema");
        let variant_facts = if self_needs_region {
            derive_variant_facts(&children.data, child_variants, &child_schemas)
        } else {
            VariantFacts::default()
        };
        let node_id = arena.push(None, child_ids);
        let mut result = rewrite(
            children.data,
            RewriteCtx {
                scope,
                scope_layer: scope_layer.map(Rc::as_ref),
                safe,
                allow_ineq: flags.allow_ineq,
                inputs: &inputs,
                props: Some(&node_props),
                child_props: &mut [],
                view: PropView::root(arena, Some(node_id)),
            },
        )?;
        let rewrite_transformed = result.transformed;
        if let Some((lc, rc)) = &join_consts {
            let join_target = match &mut result.data {
                LogicalPlan::Filter { input, .. } => input.as_mut(),
                other => other,
            };
            if drop_redundant_const_join_keys(
                join_target,
                &child_schemas[0],
                &child_schemas[1],
                lc,
                rc,
            ) {
                result.transformed = true;
            }
        }
        let final_props = if !self_needs_props {
            LogicalProperties::default()
        } else if rewrite_transformed {
            derive_rewritten_props(&result.data, node_props, &node_schema, scope)
        } else {
            node_props
        };
        let final_variants = if self_needs_region {
            if rewrite_transformed {
                derive_variant_facts(
                    &result.data,
                    vec![variant_facts],
                    std::slice::from_ref(&node_schema),
                )
            } else {
                variant_facts
            }
        } else {
            VariantFacts::default()
        };
        let keep_id = if flags.keep_cache && !result.transformed {
            Some(node_id)
        } else {
            arena.truncate(mark);
            None
        };
        let defer_flush = keep_id.is_some();
        // Truncate arena BEFORE deriving enforced state so any boundary `Rc<ExactDomainMap>`
        // drops back to refcount 1 and updates in-place in O(1).
        let final_enforced = if self_needs_region {
            derive_post_rewrite_enforced(
                &result.data,
                rewrite_transformed,
                child_enforced,
                &child_schemas,
                &node_schema,
                defer_flush,
            )
        } else {
            EnforcedFacts::default()
        };
        let direct_consts = derive_post_rewrite_direct(
            &result.data,
            rewrite_transformed,
            child_directs,
            flags.allow_ineq,
        );
        result.transformed |= children.transformed;
        if !result.transformed
            && flags.allow_ineq
            && !flags.defer
            && let (Some(id), Some(m)) = (orig_id, memo)
        {
            m.set_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV, safe);
            m.mark_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV);
        }
        return Ok(PropagateOut {
            plan: result,
            safe,
            props: final_props,
            schema: node_schema,
            cache_id: keep_id,
            variant_facts: final_variants,
            cte_scope: forwarded_scope,
            enforced: final_enforced,
            direct_consts,
        });
    }
    let (const_changed, custom) = apply_constant_rewrites(
        &mut children.data,
        flags.allow_ineq,
        safe,
        &mut child_props,
        &child_schemas,
        &inputs,
        &mut child_enforced,
        &mut child_directs,
        &mut child_variants,
        &mut child_scopes,
        forwarded_scope.clone(),
    )?;
    children.transformed |= const_changed;
    arena.truncate(mark);
    let (
        final_plan,
        final_safe,
        node_props,
        node_schema,
        enforced,
        direct_consts,
        variant_facts,
        cte_scope,
    ) = if let Some(c) = custom {
        (
            Transformed {
                data: c.plan,
                transformed: children.transformed,
            },
            c.safe,
            c.props,
            c.schema,
            c.enforced,
            c.direct_consts,
            c.variant_facts,
            c.cte_scope,
        )
    } else {
        let (node_props, node_schema) = if !self_needs_props {
            let schema = if !children.transformed
                && let (Some(id), Some(m)) = (orig_id, memo.as_deref())
            {
                m.schema_of(id)
            } else {
                Arc::new(children.data.schema())
            };
            (LogicalProperties::default(), schema)
        } else {
            let node_props = if !children.transformed
                && let (Some(id), Some(m)) = (orig_id, memo.as_deref_mut())
                && let Some(cached) = m.cached_properties(id, scope_id)
            {
                (*cached).clone()
            } else {
                let out_schema = (!children.transformed)
                    .then(|| orig_id.and_then(|id| memo.as_deref().map(|m| m.schema_of(id))))
                    .flatten();
                derive_node_props_with_output_schema(
                    &children.data,
                    scope,
                    child_props,
                    &child_schemas,
                    out_schema,
                )
            };
            let node_schema = node_props.schema.clone().expect("derived schema");
            (node_props, node_schema)
        };
        let enforced = if self_needs_region {
            derive_enforced_state(
                &children.data,
                child_enforced,
                &child_schemas,
                &node_schema,
                false,
            )
        } else {
            EnforcedFacts::default()
        };
        let direct_consts =
            derive_direct_if_needed(&children.data, child_directs, flags.allow_ineq);
        let variant_facts = if self_needs_region {
            derive_variant_facts(&children.data, child_variants, &child_schemas)
        } else {
            VariantFacts::default()
        };
        (
            children,
            safe,
            node_props,
            node_schema,
            enforced,
            direct_consts,
            variant_facts,
            forwarded_scope,
        )
    };
    let cache_id = (flags.keep_cache && is_boundary_node(&final_plan.data)).then(|| {
        let vf = (!variant_facts.is_empty()).then(|| Rc::new(variant_facts.clone()));
        arena.push_full(
            Some(Rc::new(node_props.clone())),
            cte_scope.clone(),
            vf,
            enforced.clone(),
            Vec::new(),
        )
    });
    if !final_plan.transformed
        && flags.allow_ineq
        && let (Some(id), Some(m)) = (orig_id, memo)
    {
        if self_needs_props
            && !m
                .features_of(id)
                .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
        {
            m.cache_properties_if_absent(id, scope_id, &node_props);
        }
        m.set_bool_fact(id, scope_id, crate::FACT_EQUIV_SAFE_INV, final_safe);
        m.mark_subtree_fixed(id, scope_id, crate::SUBTREE_EQUIV_INV);
    }
    Ok(PropagateOut {
        plan: final_plan,
        safe: final_safe,
        props: node_props,
        schema: node_schema,
        cache_id,
        variant_facts,
        cte_scope,
        enforced,
        direct_consts,
    })
}

fn rewrite_equivalence_node(
    mut p: LogicalPlan,
    ctx: RewriteCtx<'_>,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    let scope = ctx.scope;
    let safe = ctx.safe;
    let allow_ineq = ctx.allow_ineq;
    let inputs = ctx.inputs;
    let key_bounds = match &mut p {
        LogicalPlan::Join {
            kind: goose_ir::JoinKind::Regular(JoinType::Right),
            left,
            right,
            condition,
            ..
        } => Some((left, right, condition, None, true)),
        LogicalPlan::Join {
            kind:
                goose_ir::JoinKind::Regular(JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti),
            left,
            right,
            condition,
            ..
        } => Some((left, right, condition, None, false)),
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Asof(asof),
            condition,
            ..
        } if expr_is_infallible(&asof.left_time, Some(&left.schema_ref()))
            && expr_is_infallible(&asof.right_time, Some(&right.schema_ref())) =>
        {
            let asof_op = match asof.match_op {
                goose_ir::AsofMatchOp::GtEq => BinaryOp::GtEq,
                goose_ir::AsofMatchOp::Gt => BinaryOp::Gt,
                goose_ir::AsofMatchOp::LtEq => BinaryOp::LtEq,
                goose_ir::AsofMatchOp::Lt => BinaryOp::Lt,
            };
            Some((
                left,
                right,
                condition,
                Some((&asof.left_time, &asof.right_time, asof_op)),
                false,
            ))
        }
        _ => None,
    };
    if let Some((left, right, condition, asof_edge, reverse)) = key_bounds {
        let [left_props, right_props] = ctx.child_props else {
            unreachable!("join requires two child property entries");
        };
        let transformed = if reverse {
            propagate_key_bounds(
                (right, right_props),
                (left, left_props),
                condition.as_ref(),
                asof_edge,
                KeyBoundFlags {
                    reverse: true,
                    allow_ineq,
                    target_infallible: inputs[0],
                },
                scope,
            )?
        } else {
            propagate_key_bounds(
                (left, left_props),
                (right, right_props),
                condition.as_ref(),
                asof_edge,
                KeyBoundFlags {
                    reverse: false,
                    allow_ineq,
                    target_infallible: inputs[1],
                },
                scope,
            )?
        };
        return Ok(Transformed {
            data: p,
            transformed,
        });
    }
    if !in_region(&p) {
        return Ok(Transformed::no(p));
    }
    let props = ctx.props.expect("in-region node properties");
    if let LogicalPlan::Filter { input, predicate } = &p
        && matches!(input.as_ref(), LogicalPlan::TableScan(_))
        && !props.is_contradictory()
        && !predicate_may_have_col_edge(predicate)
    {
        return Ok(Transformed::no(p));
    }
    let schema = props
        .schema
        .as_deref()
        .map(Cow::Borrowed)
        .unwrap_or_else(|| Cow::Owned(p.schema()));
    let root_index = SchemaSlotIndex::new(&schema);
    let mut facts = Facts::new(allow_ineq);
    facts.collect(
        &p,
        scope,
        &root_index,
        safe || inputs.first() == Some(&true),
        ctx.view,
    );
    // A fallible contradiction must still run. Stop the entire region so
    // no tighter bound can circulate through the cycle next round.
    if props.is_contradictory() || facts.strict_cycle() {
        return Ok(if allow_ineq && (props.infallible || safe) {
            Transformed::yes(LogicalPlan::empty(schema.into_owned()))
        } else {
            Transformed::no(p)
        });
    }
    if facts.neighbors.is_empty() || facts.predicates.is_empty() {
        return Ok(Transformed::no(p));
    }
    let input_safe = match &p {
        LogicalPlan::Filter { .. } => safe || inputs.first().copied().unwrap_or(false),
        _ => safe || props.infallible,
    };
    if !input_safe {
        return Ok(Transformed::no(p));
    }
    // Compare with the restrictions before crossing edges. The join's output
    // properties already include equalities that may still need pushing to scans.
    #[derive(Eq, PartialEq)]
    enum BoundRank {
        Other,
        Upper(DataType, DomainCut),
        Lower(DataType, DomainCut),
        Equality,
    }
    impl Ord for BoundRank {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            let disc = |r: &Self| match r {
                Self::Other => 0u8,
                Self::Upper(..) => 1,
                Self::Lower(..) => 2,
                Self::Equality => 3,
            };
            match (self, other) {
                (Self::Upper(t1, c1), Self::Upper(t2, c2)) => {
                    t1.cmp(t2).then_with(|| c2.cmp_cut(c1))
                }
                (Self::Lower(t1, c1), Self::Lower(t2, c2)) => {
                    t1.cmp(t2).then_with(|| c1.cmp_cut(c2))
                }
                _ => disc(self).cmp(&disc(other)),
            }
        }
    }
    impl PartialOrd for BoundRank {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }
    struct QueueItem {
        rank: BoundRank,
        seq: usize,
        source: usize,
        pred: Expr,
        eq_only: bool,
    }
    impl Eq for QueueItem {}
    impl PartialEq for QueueItem {
        fn eq(&self, other: &Self) -> bool {
            self.rank == other.rank && self.seq == other.seq
        }
    }
    impl Ord for QueueItem {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            self.rank
                .cmp(&other.rank)
                .then_with(|| other.seq.cmp(&self.seq))
        }
    }
    impl PartialOrd for QueueItem {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }
    let is_ineq_transferable = |e: &Expr, field: &Field| -> bool {
        if let Some((op, _)) = literal_comparison(e, &field.data_type) {
            return matches!(
                op,
                BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
            );
        }
        matches!(
            e,
            Expr::Between {
                low,
                high,
                negated: false,
                ..
            } if low.get_type() == field.data_type && high.get_type() == field.data_type
        )
    };
    let bound_endpoint = |e: &Expr, field: &Field| -> Option<(bool /* is_lower */, DomainCut)> {
        let (op, Expr::Literal(v)) = literal_comparison(e, &field.data_type)? else {
            return None;
        };
        if v.is_null()
            || matches!(v, ScalarValue::Float32(x) if x.is_nan())
            || matches!(v, ScalarValue::Float64(x) if x.is_nan())
        {
            return None;
        }
        match op {
            BinaryOp::Gt => Some((true, DomainCut::After(v.clone()))),
            BinaryOp::GtEq => Some((true, DomainCut::Before(v.clone()))),
            BinaryOp::Lt => Some((false, DomainCut::Before(v.clone()))),
            BinaryOp::LtEq => Some((false, DomainCut::After(v.clone()))),
            _ => None,
        }
    };
    let bound_rank = |e: &Expr, field: &Field| -> BoundRank {
        if !is_ineq_transferable(e, field) {
            return BoundRank::Other;
        }
        if matches!(
            e,
            Expr::BinaryExpr {
                op: BinaryOp::Eq,
                ..
            }
        ) {
            return BoundRank::Equality;
        }
        match bound_endpoint(e, field) {
            Some((true, cut)) => BoundRank::Lower(field.data_type.clone(), cut),
            Some((false, cut)) => BoundRank::Upper(field.data_type.clone(), cut),
            None => BoundRank::Other,
        }
    };

    let mut known = facts.domains;
    let mut queued_ineq = HashMap::<usize, ProvenDomain>::new();
    let mut dispatched_ineq = HashMap::<usize, ProvenDomain>::new();
    let mut queue = std::collections::BinaryHeap::with_capacity(facts.predicates.len());
    let mut next_seq = 0usize;
    let mut push_item = |queue: &mut std::collections::BinaryHeap<QueueItem>,
                         rank: BoundRank,
                         source: usize,
                         pred: Expr,
                         eq_only: bool| {
        let seq = next_seq;
        next_seq += 1;
        queue.push(QueueItem {
            rank,
            seq,
            source,
            pred,
            eq_only,
        });
    };
    for (i, pred) in facts.predicates {
        let field = schema.field(i);
        if let Some((_, d)) = ProvenDomain::from_predicate_with_index(&pred, &root_index) {
            let d = compact(d);
            known
                .entry(i)
                .and_modify(|a| tighten_known(a, &d))
                .or_insert_with(|| d.clone());
            if expr_is_infallible(&pred, Some(&schema)) && is_ineq_transferable(&pred, field) {
                queued_ineq
                    .entry(i)
                    .and_modify(|a| *a = compact(a.intersect(&d)))
                    .or_insert(d);
            }
        }
        // Split BETWEEN endpoints independently so mixed-type bounds (e.g. Int64 low,
        // Float64 high) still prioritize each eligible endpoint in the heap while
        // restricting any residual BETWEEN to `Eq` edges only.
        if let Expr::Between {
            low,
            high,
            negated: false,
            ..
        } = &pred
            && expr_is_infallible(&pred, Some(&schema))
        {
            let Some(column) = root_index.resolved_col_ref(i) else {
                continue;
            };
            let mut both_split = true;
            for (bound_expr, is_low) in [(low.as_ref(), true), (high.as_ref(), false)] {
                let endpoint = if is_low {
                    column.clone().gte(bound_expr.clone())
                } else {
                    column.clone().lte(bound_expr.clone())
                };
                if bound_endpoint(&endpoint, field).is_some() {
                    if let Some((_, ed)) =
                        ProvenDomain::from_predicate_with_index(&endpoint, &root_index)
                    {
                        let ed = compact(ed);
                        queued_ineq
                            .entry(i)
                            .and_modify(|a| *a = compact(a.intersect(&ed)))
                            .or_insert(ed);
                    }
                    let rank = bound_rank(&endpoint, field);
                    push_item(&mut queue, rank, i, endpoint, false);
                } else {
                    both_split = false;
                }
            }
            if !both_split {
                push_item(&mut queue, BoundRank::Other, i, pred, true);
            }
            continue;
        }
        let rank = bound_rank(&pred, field);
        push_item(&mut queue, rank, i, pred, false);
    }

    let mut best_lower = HashMap::<usize, (usize, DomainCut, Expr)>::new();
    let mut best_upper = HashMap::<usize, (usize, DomainCut, Expr)>::new();
    let mut other_inferred = Vec::<(usize, usize, Expr)>::new();
    let mut inferred_seq = 0usize;

    while let Some(QueueItem {
        source,
        pred: predicate,
        eq_only,
        ..
    }) = queue.pop()
    {
        if !expr_is_infallible(&predicate, Some(&schema)) {
            continue;
        }
        let field = schema.field(source);
        if is_ineq_transferable(&predicate, field)
            && let Some((_, d)) = ProvenDomain::from_predicate_with_index(&predicate, &root_index)
        {
            if dispatched_ineq
                .get(&source)
                .is_some_and(|old| old.is_subset_of(&d))
            {
                continue;
            }
            let d = compact(d);
            dispatched_ineq
                .entry(source)
                .and_modify(|a| *a = compact(a.intersect(&d)))
                .or_insert(d);
        }
        for &(i, edge) in facts.neighbors.get(&source).into_iter().flatten() {
            if eq_only && edge != BinaryOp::Eq {
                continue;
            }
            let dest = schema.field(i);
            let Some(rewrite) = transfer_indexed(&predicate, edge, &root_index, source, i) else {
                continue;
            };
            if let Some((_, d)) = ProvenDomain::from_predicate_with_index(&rewrite, &root_index) {
                if queued_ineq.get(&i).is_some_and(|old| old.is_subset_of(&d)) {
                    continue;
                }
                // Each literal visits a column once per comparison direction and
                // strictness.
                if !ExprKey::with_index(&rewrite, &root_index).is_some_and(|k| facts.seen.insert(k))
                {
                    continue;
                }
                if is_ineq_transferable(&rewrite, dest) {
                    let queued = compact(d.clone());
                    queued_ineq
                        .entry(i)
                        .and_modify(|a| *a = compact(a.intersect(&queued)))
                        .or_insert(queued);
                }
                let rank = bound_rank(&rewrite, dest);
                let is_between = matches!(rewrite, Expr::Between { negated: false, .. });
                push_item(&mut queue, rank, i, rewrite.clone(), is_between);
                if known.get(&i).is_some_and(|old| old.is_subset_of(&d)) {
                    continue;
                }
                let d = compact(d);
                known
                    .entry(i)
                    .and_modify(|a| tighten_known(a, &d))
                    .or_insert(d);
            } else if dest.data_type == DataType::Variant {
                if !ExprKey::with_index(&rewrite, &root_index).is_some_and(|k| facts.seen.insert(k))
                {
                    continue;
                }
                let is_between = matches!(rewrite, Expr::Between { negated: false, .. });
                push_item(&mut queue, BoundRank::Other, i, rewrite.clone(), is_between);
            } else {
                continue;
            }
            let seq = inferred_seq;
            inferred_seq += 1;
            if let Some((is_lower, cut)) = bound_endpoint(&rewrite, dest) {
                let (map, better) = if is_lower {
                    (&mut best_lower, std::cmp::Ordering::Greater)
                } else {
                    (&mut best_upper, std::cmp::Ordering::Less)
                };
                match map.entry(i) {
                    std::collections::hash_map::Entry::Occupied(mut e)
                        if cut.cmp_cut(&e.get().1) == better =>
                    {
                        *e.get_mut() = (seq, cut, rewrite);
                    }
                    std::collections::hash_map::Entry::Vacant(v) => {
                        v.insert((seq, cut, rewrite));
                    }
                    _ => {}
                }
            } else {
                other_inferred.push((seq, i, rewrite));
            }
        }
    }
    let mut col_first_seq = HashMap::<usize, usize>::new();
    let mut candidates =
        Vec::with_capacity(other_inferred.len() + best_lower.len() + best_upper.len());
    let mut record_cand = |seq: usize, kind: u8, i: usize, pred: Expr| {
        col_first_seq
            .entry(i)
            .and_modify(|m| *m = (*m).min(seq))
            .or_insert(seq);
        candidates.push((seq, kind, i, pred));
    };
    for (seq, i, pred) in other_inferred {
        record_cand(seq, 0, i, pred);
    }
    for (i, (seq, _, pred)) in best_lower {
        record_cand(seq, 1, i, pred);
    }
    for (i, (seq, _, pred)) in best_upper {
        record_cand(seq, 2, i, pred);
    }
    candidates.sort_by_key(|(seq, kind, i, _)| (col_first_seq[i], *kind, *seq));
    let mut implies_memo =
        HashMap::<(usize, ProvenDomain, Option<ProvenDomain>), Option<bool>>::new();
    let mut inferred = Vec::with_capacity(candidates.len());
    for (_, _, i, rewrite) in candidates {
        if !facts.boundaries.get(&i).is_some_and(|b| {
            if let Some((_, d)) = ProvenDomain::from_predicate_with_index(&rewrite, &root_index) {
                // Consult `ExactDomainMap` for both single-interval and multi-range
                // candidates, memoizing by shared `ExactSlotDomain` identity so aliases
                // never repeat expensive discrete exclusion scans.
                let exact_implied = b.exact.and_then(|m| {
                    let Some(entry) = m.slot_entry(b.slot) else {
                        return Some(false);
                    };
                    if Rc::strong_count(entry) > 1 {
                        let key = (
                            Rc::as_ptr(entry) as usize,
                            d.clone(),
                            b.props_domain.cloned(),
                        );
                        *implies_memo
                            .entry(key)
                            .or_insert_with(|| entry.implies(&d, b.props_domain))
                    } else {
                        entry.implies(&d, b.props_domain)
                    }
                });
                // A fragmented exact cache cannot disprove enforcement
                // through casts. Skip this optional inference on overflow.
                if b.exact.is_some() && exact_implied != Some(false) {
                    return true;
                }
                let is_not_opaque = if d.ranges().len() <= 1 {
                    b.opaque_single == Some(false)
                } else {
                    b.opaque_multi == Some(false)
                };
                if is_not_opaque {
                    return false;
                }
            }
            EnforcedState::new().prove(
                b.plan,
                &rewrite,
                scope,
                &[],
                b.cached_scope.as_deref(),
                ctx.scope_layer,
            ) != Enforced::No
        }) {
            inferred.push(rewrite);
        }
    }
    match combine_conjunction(inferred) {
        Some(predicate) => Ok(Transformed::yes(LogicalPlan::Filter {
            input: Box::new(p),
            predicate,
        })),
        None => Ok(Transformed::no(p)),
    }
}

impl OptimizerRule for EquivalencePropagation {
    fn name(&self) -> &'static str {
        "EquivalencePropagation"
    }
    fn optimize(&self, plan: LogicalPlan) -> Result<(LogicalPlan, bool), goose_ir::IrError> {
        let analysis = CteBlockAnalysis::analyze(&plan);
        let mut arena = PropArena::default();
        let mut root_scope = Scope::new();
        let empty_env = CteEnv::empty();
        let out = propagate(
            plan,
            &mut root_scope,
            None,
            PropagateFlags {
                defer: false,
                keep_cache: false,
                allow_ineq: true,
                need_region_facts: true,
                need_props: false,
            },
            &analysis,
            &mut arena,
            None,
            None,
            ScopeId::EMPTY,
            &empty_env,
            &mut rewrite_equivalence_node,
        )?;
        Ok((out.plan.data, out.plan.transformed))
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
        let out = propagate(
            plan,
            &mut root_scope,
            None,
            PropagateFlags {
                defer: false,
                keep_cache: false,
                allow_ineq: true,
                need_region_facts: false,
                need_props: false,
            },
            &analysis,
            &mut arena,
            Some(memo),
            Some(root_id),
            ScopeId::EMPTY,
            &empty_env,
            &mut rewrite_equivalence_node,
        )?;
        let out_id = (!out.plan.transformed).then_some(root_id);
        Ok((out.plan.data, out.plan.transformed, out_id))
    }
}
