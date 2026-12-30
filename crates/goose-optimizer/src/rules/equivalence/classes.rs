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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::split_conjunction_ref;

use crate::rules::equivalence::bound;
use crate::rules::equivalence::bound_in_root_from_schema;
use crate::rules::equivalence::bound_in_root_indexed;
use crate::rules::equivalence::child_slot_in_root_indexed;
use crate::rules::equivalence::compact;
use crate::rules::equivalence::constrained_column;
use crate::rules::equivalence::constrained_column_in;
use crate::rules::equivalence::domain_to_predicates;
use crate::rules::equivalence::implied;
use crate::rules::equivalence::propagate::Region;
use crate::rules::equivalence::propagate::in_region;
use crate::rules::equivalence::resolved_slot;
use crate::rules::equivalence::resolved_slot_in;
#[cfg(feature = "test-utils")]
use crate::rules::equivalence::test_counters::TEST_KEY_INTERVALS;
use crate::support::bindings::ExprKey;
use crate::support::bindings::all_conjuncts_ref;
use crate::support::bindings::column_id;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::slot;
use crate::support::bindings::substitute_columns;

pub(crate) fn predicate_may_have_col_edge(e: &Expr) -> bool {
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
pub(crate) fn literal(e: &Expr) -> bool {
    matches!(e, Expr::Literal(_))
}

pub(crate) fn literal_comparison<'a>(e: &'a Expr, dt: &DataType) -> Option<(BinaryOp, &'a Expr)> {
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

pub(crate) fn restrictions(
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

/// Restate a restriction on `source` for `dest`, given that both columns are equal.
pub(crate) fn transfer_indexed(
    p: &Expr,
    root_index: &SchemaSlotIndex<'_>,
    source: usize,
    dest: usize,
) -> Option<Expr> {
    let schema = root_index.schema();
    let (from, to) = (schema.field(source), schema.field(dest));
    let pred = rename_constraint(p.clone(), &root_index.resolved_col_ref(dest)?);
    if from.data_type == to.data_type {
        return Some(pred);
    }
    // Only an explicit widening edge can connect different integer types.
    goose_ir::transform_expr_up_opt(pred, &mut |e| match e {
        Expr::Literal(ref v) if v.data_type() == from.data_type => Some(Transformed::yes(lit(
            ScalarValue::from_integer(v.as_integer()?, &to.data_type).ok()?,
        ))),
        Expr::Literal(_) => None,
        _ => Some(Transformed::no(e)),
    })
    .map(|r| r.data)
}

pub(crate) fn transfer_directed_bound(
    p: &Expr,
    edge: BinaryOp,
    dt: &DataType,
    target: Expr,
) -> Option<Expr> {
    if let Expr::Between {
        low,
        high,
        negated: false,
        ..
    } = p
    {
        let (endpoint_op, bound) = if matches!(edge, BinaryOp::Lt | BinaryOp::LtEq) {
            (BinaryOp::LtEq, high.as_ref())
        } else {
            (BinaryOp::GtEq, low.as_ref())
        };
        if let Expr::Literal(v) = bound
            && !v.is_null()
            && v.data_type() == *dt
        {
            let op = match (edge, endpoint_op) {
                (BinaryOp::LtEq, BinaryOp::LtEq) => BinaryOp::LtEq,
                (BinaryOp::GtEq, BinaryOp::GtEq) => BinaryOp::GtEq,
                (BinaryOp::Lt | BinaryOp::LtEq, BinaryOp::Lt | BinaryOp::LtEq) => BinaryOp::Lt,
                (BinaryOp::Gt | BinaryOp::GtEq, BinaryOp::Gt | BinaryOp::GtEq) => BinaryOp::Gt,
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
        && matches!(
            edge,
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
        )
    {
        let want_max = matches!(edge, BinaryOp::Lt | BinaryOp::LtEq);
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
        (_, BinaryOp::Eq) => edge,
        (BinaryOp::LtEq, BinaryOp::LtEq) => BinaryOp::LtEq,
        (BinaryOp::GtEq, BinaryOp::GtEq) => BinaryOp::GtEq,
        (BinaryOp::Lt | BinaryOp::LtEq, BinaryOp::Lt | BinaryOp::LtEq) => BinaryOp::Lt,
        (BinaryOp::Gt | BinaryOp::GtEq, BinaryOp::Gt | BinaryOp::GtEq) => BinaryOp::Gt,
        _ => return None,
    };
    Some(goose_ir::binary(target, op, value.clone()))
}

pub(crate) struct Facts {
    pub(crate) allow_ineq: bool,
    pub(crate) has_strict_edge: bool,
    // Each edge describes the target relative to the source.
    pub(crate) neighbors: BTreeMap<usize, Vec<(usize, BinaryOp)>>,
    pub(crate) predicates: Vec<(usize, Expr)>,
    pub(crate) seen: HashSet<ExprKey>,
    pub(crate) domains: HashMap<usize, ProvenDomain>,
    // The slot of the region input that supplies each column, with that input's facts.
    boundaries: HashMap<usize, (Arc<LogicalProperties>, usize)>,
}
impl Facts {
    pub(crate) fn new(allow_ineq: bool) -> Self {
        Self {
            allow_ineq,
            has_strict_edge: false,
            neighbors: BTreeMap::new(),
            predicates: Vec::new(),
            seen: HashSet::new(),
            domains: HashMap::new(),
            boundaries: HashMap::new(),
        }
    }
    pub(crate) fn has_equality(&self) -> bool {
        let mut edges = self.neighbors.values().flatten();
        edges.any(|(_, op)| *op == BinaryOp::Eq)
    }
    /// Whether the region input that supplies slot `i` already satisfies `pred`.
    pub(crate) fn enforced(&self, i: usize, pred: &Expr, domain: Option<&ProvenDomain>) -> bool {
        self.boundaries.get(&i).is_some_and(|(props, slot)| {
            domain.is_some_and(|d| props.slot_within(*slot, d))
                || props
                    .schema
                    .as_deref()
                    .is_some_and(|schema| implied(props, pred, schema))
        })
    }
    pub(crate) fn edge(
        &mut self,
        root_index: &SchemaSlotIndex<'_>,
        l: &Expr,
        op: BinaryOp,
        r: &Expr,
    ) {
        if !self.allow_ineq && op != BinaryOp::Eq {
            return;
        }
        let ty = l.get_type();
        // Variant equality is transitive for filter propagation (never column substitution),
        // and only when `allow_ineq` permits non-substitutable predicate derivation.
        if ty != r.get_type()
            || (!is_substitutable_eq_type(&ty)
                && !(self.allow_ineq && op == BinaryOp::Eq && ty == DataType::Variant))
        {
            return;
        }
        if op != BinaryOp::Eq
            && (!matches!(
                op,
                BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
            ) || matches!(ty, DataType::Boolean | DataType::Null))
        {
            return;
        }
        let key = |e: &Expr| match e {
            Expr::Cast { expr, data_type }
                if self.allow_ineq
                    && op == BinaryOp::Eq
                    && data_type.is_integer()
                    && expr.get_type().is_integer()
                    && expr.get_type().widens_to(data_type) =>
            {
                resolved_slot_in(expr, root_index)
            }
            _ => resolved_slot_in(e, root_index),
        };
        if let (Some(l), Some(r)) = (key(l), key(r))
            && (l != r || matches!(op, BinaryOp::Lt | BinaryOp::Gt))
        {
            if matches!(op, BinaryOp::Lt | BinaryOp::Gt) {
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
    pub(crate) fn strict_cycle(&self) -> bool {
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
                    if !matches!(op, BinaryOp::Eq | BinaryOp::Lt | BinaryOp::LtEq) {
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
                if op == BinaryOp::Lt && comp.get(&dst) == Some(&sc) {
                    return true;
                }
            }
        }
        false
    }

    #[stacksafe::stacksafe]
    pub(crate) fn record(&mut self, root_index: &SchemaSlotIndex<'_>, p: &Expr) {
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
    pub(crate) fn collect(
        &mut self,
        p: &LogicalPlan,
        root_index: &SchemaSlotIndex<'_>,
        joins_safe: bool,
        region: &Region,
    ) {
        let root = root_index.schema();
        match p {
            LogicalPlan::Filter { input, predicate } => {
                let in_schema = input.schema_ref();
                let same_as_root = std::ptr::eq(in_schema.as_ref(), root);
                let mut saw_fallible = false;
                all_conjuncts_ref(predicate, &mut |c| {
                    if !crate::rules::predicate_pushdown::expr_is_total_for_filter(c, &in_schema) {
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
                        for box_pred in crate::support::disjunction::scan_bounds(c, &in_schema) {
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
                    self.collect(input, root_index, joins_safe, region);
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
                if let Some(cond) = condition {
                    let (ls, rs) = (left.schema_ref(), right.schema_ref());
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
                let unknown = Region::Input(None);
                let (l, r) = match region {
                    Region::Join(sides) => (&sides.0, &sides.1),
                    Region::Input(_) => (&unknown, &unknown),
                };
                self.collect(left, root_index, true, l);
                self.collect(right, root_index, true, r);
            }
            _ => {
                let Region::Input(Some(props)) = region else {
                    return;
                };
                let schema = p.schema_ref();
                let root_col = |i: usize| child_slot_in_root_indexed(&schema, i, root_index);
                let infer = !matches!(p, LogicalPlan::Join { .. } | LogicalPlan::Unnest { .. });
                for i in 0..schema.len() {
                    if let Some((output, _)) = root_col(i) {
                        self.boundaries.insert(output, (Arc::clone(props), i));
                        if !infer {
                            continue;
                        }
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
                if self.allow_ineq && infer {
                    for class in &props.equivalences {
                        for pair in class.windows(2) {
                            if let (Some((_, a)), Some((_, b))) =
                                (root_col(pair[0]), root_col(pair[1]))
                            {
                                self.edge(root_index, &a, BinaryOp::Eq, &b);
                            }
                        }
                    }
                }
            }
        }
    }
}
pub(crate) fn key_constraints(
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

pub(crate) fn bare_resolves(schema: &Schema, i: usize) -> bool {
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
pub(crate) fn constraints(plan: &LogicalPlan, key: usize, bare_only: bool) -> Vec<Expr> {
    let mut out = Vec::new();
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            let input_schema = input.schema_ref();
            if !bare_only || bare_resolves(&input_schema, key) {
                out.extend(
                    split_conjunction_ref(predicate)
                        .into_iter()
                        .filter_map(|p| bound(p, &input_schema))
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
            let expr =
                exprs.get(key).or_else(|| {
                    let LogicalPlan::Aggregate {
                        group_exprs,
                        grouping_sets,
                        aggr_exprs,
                        default_groups,
                        ..
                    } = plan
                    else {
                        return None;
                    };
                    if !default_groups.is_empty()
                        || !grouping_sets.is_empty()
                        || group_exprs.is_empty()
                    {
                        return None;
                    }
                    let Expr::Aggregate {
                        func:
                            goose_ir::AggFunc::Min
                            | goose_ir::AggFunc::Max
                            | goose_ir::AggFunc::AnyValue,
                        args,
                        filter: None,
                        ..
                    } = aggr_exprs.get(key.checked_sub(group_exprs.len())?)?
                    else {
                        return None;
                    };
                    match args.as_slice() {
                        [arg] => Some(arg),
                        _ => None,
                    }
                });
            if let Some(expr) = expr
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
                    if in_schema.field(src).data_type == target_field.data_type
                        && (!bare_only || bare_resolves(&in_schema, src))
                    {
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
pub(crate) fn rename_constraint(p: Expr, target: &Expr) -> Expr {
    substitute_columns(p, |c| column_id(c).map(|_| target.clone())).data
}
