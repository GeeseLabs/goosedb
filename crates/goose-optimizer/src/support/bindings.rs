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

//! Positional column binding and expression identity for optimizer rewrites.
use std::cell::OnceCell;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinKind;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::combine_conjunction;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::physical_expr_eq;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::transform_expr_up_infallible;
use goose_ir::transform_expr_up_opt;
use goose_ir::transform_plan_exprs_opt;
use goose_ir::try_transform_expr_up;

/// Memo children preserve definition order, including repeated IDs, with the
/// body last. Discard a stale hint as a unit, never pairing a body with a definition.
pub(crate) fn cte_children(
    memo: &mut PlanMemo,
    id: PlanId,
    ctes: &[CteDef],
    body: &LogicalPlan,
) -> (Vec<PlanId>, PlanId) {
    if let Some((&body_id, defs)) = memo.child_ids_of(id).split_last()
        && defs.len() == ctes.len()
    {
        return (defs.to_vec(), body_id);
    }
    (
        ctes.iter().map(|def| memo.intern(&def.plan)).collect(),
        memo.intern(body),
    )
}

pub(crate) fn column_id(e: &Expr) -> Option<ColumnId> {
    if let Expr::Column { id, .. } = e
        && id.is_bound()
    {
        Some(*id)
    } else {
        None
    }
}

/// Returns `true` when `node` carries no non-trivial scalar expressions that
/// expression-only rules (`Canonicalize`, `ConstantFolding`) could simplify.
pub(crate) fn skip_trivial_expr_node(node: &LogicalPlan) -> bool {
    matches!(
        node,
        LogicalPlan::Limit { .. }
            | LogicalPlan::WithCtes { .. }
            | LogicalPlan::CteRef { .. }
            | LogicalPlan::Union { .. }
            | LogicalPlan::Values { .. }
    ) || matches!(
        node,
        LogicalPlan::Join {
            kind: JoinKind::Regular(_),
            condition: None,
            ..
        }
    ) || matches!(
        node,
        LogicalPlan::Project { exprs, .. }
            if exprs
                .iter()
                .all(|e| matches!(e, Expr::Column { .. } | Expr::Literal(_)))
    ) || matches!(
        node,
        LogicalPlan::Sort { exprs, .. }
            if exprs
                .iter()
                .all(|s| matches!(&s.expr, Expr::Column { .. } | Expr::Literal(_)))
    )
}

/// Resolves the input schema against which `node`'s own expressions bind using cached
/// memo schemas on `node_id` and `child_ids`, avoiding redundant schema merges.
pub(crate) fn memo_node_expr_schema(
    node: &LogicalPlan,
    node_id: PlanId,
    child_ids: &[PlanId],
    memo: &PlanMemo,
) -> Arc<Schema> {
    match node {
        LogicalPlan::Join { .. } => {
            let ls = memo.schema_of(child_ids[0]);
            let rs = memo.schema_of(child_ids[1]);
            let js = memo.schema_of(node_id);
            if js.len() == ls.len() + rs.len()
                && js.fields[..ls.len()] == ls.fields
                && js.fields[ls.len()..] == rs.fields
            {
                js
            } else {
                Arc::new(ls.merge(&rs))
            }
        }
        LogicalPlan::TableScan(_) => memo.schema_of(node_id),
        _ if child_ids.len() == 1 => memo.schema_of(child_ids[0]),
        _ => Arc::new(node.schema()),
    }
}

/// Returns `true` when `value` is within the string/variant byte bound permitted for constant
/// folding.
pub(crate) fn is_small_literal(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Utf8(text) => text.len() <= goose_function::MAX_STRING_BYTES,
        ScalarValue::Variant(value) => value.as_bytes().len() <= goose_function::MAX_STRING_BYTES,
        _ => true,
    }
}

/// Visits every leaf conjunct of an `AND` tree in left-to-right order,
/// short-circuiting as soon as `visit` returns `false`.
#[stacksafe::stacksafe]
pub(crate) fn all_conjuncts_ref<'a>(
    expr: &'a Expr,
    visit: &mut impl FnMut(&'a Expr) -> bool,
) -> bool {
    if let Expr::BinaryExpr {
        left,
        op: BinaryOp::And,
        right,
        ..
    } = expr
    {
        all_conjuncts_ref(left, visit) && all_conjuncts_ref(right, visit)
    } else {
        visit(expr)
    }
}

/// Visits every leaf conjunct of an `AND` tree in left-to-right order without cloning.
pub(crate) fn for_each_conjunct_ref<'a>(expr: &'a Expr, visit: &mut impl FnMut(&'a Expr)) {
    all_conjuncts_ref(expr, &mut |part| {
        visit(part);
        true
    });
}

/// Returns `true` when `plan` is a pure grouping `Aggregate` with non-empty `group_exprs`
/// and no aggregate expressions, grouping sets, or default groups.
pub(crate) fn is_grouping_only_aggregate(plan: &LogicalPlan) -> bool {
    matches!(
        plan,
        LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            ..
        } if !group_exprs.is_empty()
            && grouping_sets.is_empty()
            && aggr_exprs.is_empty()
            && default_groups.is_empty()
    )
}

/// Returns `true` when `plan` is a pure grouping `Aggregate` whose `group_exprs` resolve
/// positionally `0..input.schema().len()` in order (row-level deduplication, independent of
/// output field names/qualifiers).
pub(crate) fn is_positional_distinct_aggregate(plan: &LogicalPlan) -> bool {
    let LogicalPlan::Aggregate {
        input,
        group_exprs,
        schema,
        ..
    } = plan
    else {
        return false;
    };
    if !is_grouping_only_aggregate(plan) {
        return false;
    }
    let input_schema = input.schema_ref();
    if group_exprs.len() != input_schema.len() || schema.len() != input_schema.len() {
        return false;
    }
    let index = (input_schema.len() > 16).then(|| SchemaSlotIndex::new(&input_schema));
    group_exprs.iter().enumerate().all(|(i, expr)| {
        matches!(
            expr,
            Expr::Column { id, .. } if match &index {
                Some(idx) => idx.first_by_id(*id) == Some(i),
                None => input_schema.index_of_id(*id) == Some(i),
            }
        )
    })
}

/// Returns `true` when every field in `schema` has a unique, bound [`ColumnId`].
pub(crate) fn has_unique_bound_ids(schema: &Schema) -> bool {
    if schema.len() <= 16 {
        return schema.fields.iter().enumerate().all(|(i, f)| {
            f.column_id().is_bound() && schema.index_of_id(f.column_id()) == Some(i)
        });
    }
    let mut seen = HashSet::with_capacity(schema.len());
    schema
        .fields
        .iter()
        .all(|f| f.column_id().is_bound() && seen.insert(f.column_id()))
}

/// Returns `true` when `left` and `right` share no bound [`ColumnId`].
pub(crate) fn schemas_disjoint_bound_ids(left: &Schema, right: &Schema) -> bool {
    if left.len() <= 16 || right.len() <= 16 {
        return left
            .fields
            .iter()
            .all(|f| !f.column_id().is_bound() || right.index_of_id(f.column_id()).is_none());
    }
    let right_ids: HashSet<ColumnId> = right
        .fields
        .iter()
        .map(goose_ir::Field::column_id)
        .filter(|id| id.is_bound())
        .collect();
    left.fields
        .iter()
        .all(|f| !f.column_id().is_bound() || !right_ids.contains(&f.column_id()))
}

/// Returns `true` when the right side of a join with `kind` and `condition` is
/// insensitive to duplicate rows (semi/anti/mark joins with deterministic predicates).
pub(crate) fn is_duplicate_insensitive_join_right(
    kind: &goose_ir::JoinKind,
    condition: Option<&Expr>,
) -> bool {
    if !condition.is_none_or(Expr::is_deterministic_scalar) {
        return false;
    }
    match kind {
        goose_ir::JoinKind::Regular(
            goose_ir::JoinType::LeftSemi
            | goose_ir::JoinType::LeftAnti
            | goose_ir::JoinType::LeftMark
            | goose_ir::JoinType::LeftMarkIn,
        ) => true,
        goose_ir::JoinKind::MarkIn(spec) => {
            spec.left_expr.is_deterministic_scalar() && spec.right_expr.is_deterministic_scalar()
        }
        _ => false,
    }
}

/// Peels any stack of column-only `Project`s over `plan`, returning the underlying plan
/// and the composed positional map from output slots to slots of that underlying plan.
/// Returns `None` if a `Project` contains a non-column expression or an unresolvable column.
pub(crate) fn peel_column_projects(mut plan: &LogicalPlan) -> Option<(&LogicalPlan, Vec<usize>)> {
    let mut slots: Vec<usize> = (0..plan.schema_ref().len()).collect();
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = plan
    {
        if exprs.len() != schema.len() {
            return None;
        }
        let source = input.schema_ref();
        let index = (exprs.len() > 8 && source.len() > 16).then(|| SchemaSlotIndex::new(&source));
        let step = exprs
            .iter()
            .map(|e| match &index {
                Some(idx) => idx.unique_slot(e),
                None => goose_ir::properties::column_slot(e, &source),
            })
            .collect::<Option<Vec<_>>>()?;
        for i in &mut slots {
            *i = step[*i];
        }
        plan = input;
    }
    Some((plan, slots))
}

pub(crate) fn expr_has_subquery_or_outer(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::Exists { .. }
                | Expr::InSubquery { .. }
                | Expr::ScalarSubquery(_)
                | Expr::OuterColumn { .. }
        )
    })
}

pub(crate) fn wrap_filter(input: LogicalPlan, predicates: Vec<Expr>) -> LogicalPlan {
    match combine_conjunction(predicates) {
        Some(predicate) => LogicalPlan::Filter {
            input: Box::new(input),
            predicate,
        },
        None => input,
    }
}

pub(crate) fn push_child_filter(child: &mut LogicalPlan, predicates: Vec<Expr>) -> bool {
    let Some(predicate) = combine_conjunction(predicates) else {
        return false;
    };
    let inner = child.take();
    *child = LogicalPlan::Filter {
        input: Box::new(inner),
        predicate,
    };
    true
}

/// Rebinds bound column references in `expr` using `map_id`, returning `(new_id, new_qualifier)`.
/// When `new_qualifier` is `Some(q)`, updates `qualifier` only if the column already carried one.
pub(crate) fn rebind_expr_ids(
    expr: &mut Expr,
    mut map_id: impl FnMut(ColumnId) -> Option<(ColumnId, Option<Option<String>>)>,
) {
    *expr = transform_expr_up_infallible(expr.take(), &mut |mut e| {
        if let Expr::Column { id, qualifier, .. } = &mut e
            && let Some((new_id, new_qual)) = map_id(*id)
        {
            *id = new_id;
            if let Some(q) = new_qual
                && qualifier.is_some()
            {
                *qualifier = q;
            }
            return Transformed::yes(e);
        }
        Transformed::no(e)
    })
    .data;
}

/// Rewrite local columns once, without descending into replacements or nested plans.
/// The caller decides whether a nonlocal reference or query boundary invalidates the rewrite.
fn try_substitute_columns<E>(
    expr: Expr,
    mut replace: impl FnMut(&Expr) -> Option<Expr>,
    unmapped: impl Fn(&Expr) -> Result<(), E>,
) -> Result<Transformed<Expr>, E> {
    try_transform_expr_up(expr, &mut |e| {
        match &e {
            Expr::Column { .. } => {
                if let Some(value) = replace(&e) {
                    return Ok(Transformed::yes(value));
                }
                unmapped(&e)?;
            }
            Expr::OuterColumn { .. }
            | Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::ScalarSubquery(_) => unmapped(&e)?,
            _ => {}
        }
        Ok(Transformed::no(e))
    })
}

/// Require every reference to map within a single scope.
pub(crate) fn map_columns(e: &Expr, map: impl FnMut(&Expr) -> Option<Expr>) -> Option<Expr> {
    try_substitute_columns(e.clone(), map, |_| Err(()))
        .ok()
        .map(|r| r.data)
}

/// Require a mapping for every local column, retaining outer references and nested plans.
pub(crate) fn map_inner_columns(
    expr: Expr,
    map: impl FnMut(&Expr) -> Option<Expr>,
) -> Option<Expr> {
    try_substitute_columns(expr, map, |e| match e {
        Expr::Column { .. } => Err(()),
        _ => Ok(()),
    })
    .ok()
    .map(|r| r.data)
}

/// Keep unmatched local columns, outer references and nested plans intact.
pub(crate) fn substitute_columns(
    expr: Expr,
    replace: impl FnMut(&Expr) -> Option<Expr>,
) -> Transformed<Expr> {
    let Ok(result) =
        try_substitute_columns(expr, replace, |_| Ok::<_, std::convert::Infallible>(()));
    result
}

pub fn substitute_by_id(expr: Expr, replacements: &HashMap<ColumnId, Expr>) -> Expr {
    if replacements.is_empty() {
        return expr;
    }
    substitute_columns(expr, |c| replacements.get(&column_id(c)?).cloned()).data
}

/// Equal layouts replay directly. All other consumers share the same first-match
/// producer index when checking that a retained key stays at its position.
pub(crate) struct Replay<'a> {
    producer: &'a Schema,
    index: OnceCell<SchemaSlotIndex<'a>>,
}

impl<'a> Replay<'a> {
    pub(crate) fn new(producer: &'a Schema) -> Self {
        Self {
            producer,
            index: OnceCell::new(),
        }
    }

    pub(crate) fn producer(&self) -> &'a Schema {
        self.producer
    }

    pub(crate) fn index(&self) -> &SchemaSlotIndex<'a> {
        self.index
            .get_or_init(|| SchemaSlotIndex::new(self.producer))
    }

    pub(crate) fn matches<'b>(&'b self, consumer: &'b Schema) -> impl Fn(usize) -> bool + 'b {
        let producer = self.producer;
        let index = (producer != consumer).then(|| self.index());
        move |i| {
            i < producer.len()
                && index.is_none_or(|index| {
                    if producer.len() != consumer.len() {
                        return false;
                    }
                    let p = producer.field(i);
                    let c = consumer.field(i);
                    if p.data_type != c.data_type {
                        return false;
                    }
                    let id = c.column_id();
                    id.is_bound()
                        && (index.first_by_id(id) == Some(i)
                            || (index.first_by_id(id).is_none()
                                && p.name == c.name
                                && p.nullable == c.nullable))
                })
        }
    }
}

pub fn slot(e: &Expr, schema: &Schema) -> Option<usize> {
    goose_ir::properties::column_slot(e, schema)
}

/// Require the bare reference to resolve back to its original slot.
pub(crate) fn column_at(schema: &Schema, i: usize) -> Option<Expr> {
    let e = col_ref(schema.fields.get(i)?);
    (slot(&e, schema) == Some(i)).then_some(e)
}

pub(crate) fn resolved_col_ref(schema: &Schema, i: usize) -> Option<Expr> {
    goose_ir::properties::resolved_col_ref(schema, i)
}

/// Return the only slot referenced, rejecting unresolved or mixed inputs.
pub fn single_slot(expr: &Expr, resolve: impl Fn(&Expr) -> Option<usize>) -> Option<usize> {
    let mut found = None;
    let invalid = expr.any_expr(&mut |e| {
        if !matches!(e, Expr::Column { .. }) {
            return false;
        }
        let Some(i) = resolve(e) else { return true };
        found.replace(i).is_some_and(|prior| prior != i)
    });
    (!invalid).then_some(found).flatten()
}

/// Canonicalizes column references to dense positional [`ColumnId`] slots (`1..=N`) with empty
/// display names so structural equality never relies on stringified slot indices.
/// Only use these IDs for comparisons. A join's right input starts after its left input.
pub fn positional_key(e: &Expr, s: &Schema, start: usize) -> Option<Expr> {
    map_columns(e, |c| positional_column(s, slot(c, s)?, start))
}

fn positional_column(s: &Schema, idx: usize, start: usize) -> Option<Expr> {
    let pos_id = ColumnId(u32::try_from(start + idx + 1).ok()?);
    Some(col_with_id(
        pos_id,
        None,
        String::new(),
        s.field(idx).data_type.clone(),
    ))
}

/// Hash by structural identity, then verify cached types and literal encodings.
/// Only resolved slots can participate in a rewrite within a schema.
#[derive(Eq)]
pub(crate) struct ExprKey(Expr);

impl ExprKey {
    /// Preserve original names, qualifiers, cached types and literal encodings.
    /// Non-deterministic expressions never share an equivalence key.
    pub(crate) fn unbound(e: &Expr) -> Option<Self> {
        e.intrinsic_properties().can_cse().then(|| Self(e.clone()))
    }

    pub fn new(e: &Expr, schema: &Schema) -> Option<Self> {
        if !e.intrinsic_properties().can_cse() {
            return None;
        }
        positional_key(e, schema, 0).map(Self)
    }

    pub(crate) fn with_index(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<Self> {
        if !e.intrinsic_properties().can_cse() {
            return None;
        }
        map_columns(e, |c| {
            positional_column(index.schema(), index.unique_slot(c)?, 0)
        })
        .map(Self)
    }
}

impl std::hash::Hash for ExprKey {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl PartialEq for ExprKey {
    fn eq(&self, other: &Self) -> bool {
        same_physical_expr(&self.0, &other.0)
    }
}

pub(crate) fn same_in_schema(a: &Expr, b: &Expr, schema: &Schema) -> bool {
    ExprKey::new(a, schema)
        .zip(ExprKey::new(b, schema))
        .is_some_and(|(a, b)| a == b)
}

/// Structural equality ignores cached types, bound names and some literal encodings.
/// Delegate directly to `goose_ir::memo::physical_expr_eq` for allocation-free comparison.
pub fn same_physical_expr(a: &Expr, b: &Expr) -> bool {
    physical_expr_eq(a, b)
}

// Structural plan equality can equate different observable encodings.
fn is_repr_sensitive(v: &ScalarValue) -> bool {
    match v {
        ScalarValue::Float32(x) => *x == 0.0 || x.is_nan(),
        ScalarValue::Float64(x) => *x == 0.0 || x.is_nan(),
        ScalarValue::Decimal128(..) | ScalarValue::Variant(_) => true,
        _ => false,
    }
}

pub(crate) fn canonical_expr(e: &Expr, s: &Schema) -> Option<Expr> {
    // Positional binding already rejects nested query scopes.
    let e = positional_key(e, s, 0)?;
    canonicalize_positioned_expr(e)
}

fn canonical_expr_with_index(e: &Expr, index: &SchemaSlotIndex<'_>) -> Option<Expr> {
    let e = map_columns(e, |c| {
        positional_column(index.schema(), index.unique_slot(c)?, 0)
    })?;
    canonicalize_positioned_expr(e)
}

fn canonicalize_positioned_expr(e: Expr) -> Option<Expr> {
    transform_expr_up_opt(e, &mut |mut e| match &mut e {
        Expr::Literal(v) if is_repr_sensitive(v) => None,
        Expr::ScalarFunction { func, .. } if !func.is_deterministic() => None,
        _ => Some(Transformed::no(e)),
    })
    .map(|r| r.data)
}

/// Ordering by all input fields makes truncation deterministic even with
/// duplicates: equal ordering tuples have identical observable payloads.
fn orders_full_rows(keys: &[SortExpr], input: &Schema) -> bool {
    if keys.len() < input.len() {
        return false;
    }
    if input.is_empty() {
        return true;
    }
    let index = SchemaSlotIndex::new(input);
    let mut covered = vec![false; input.len()];
    let mut remaining = input.len();
    for key in keys {
        if let Some(i) = index.unique_slot(&key.expr)
            && !covered[i]
        {
            covered[i] = true;
            remaining -= 1;
            if remaining == 0 {
                return true;
            }
        }
    }
    false
}

/// Scan filters bind to the full input before projection, plus any derived sub-column slots.
pub(crate) fn scan_schema(s: &goose_ir::TableScanSpec) -> Schema {
    if let Ok(full) = s.filter_schema() {
        return full;
    }
    let mut full = s.schema.clone();
    for f in &mut full.fields {
        if f.qualifier.is_none() {
            f.qualifier = Some(s.table_name.clone());
        }
    }
    full
}

/// An ID absent from a projected scan can still name a different, hidden field
/// in the full scan. Only copy a predicate when both lookups agree.
pub(crate) fn same_scan_slots(
    e: &Expr,
    projected: &Schema,
    full: &Schema,
    indices: &[usize],
) -> bool {
    !e.any_expr(&mut |c| {
        matches!(c, Expr::Column { .. })
            && slot(c, projected)
                .and_then(|i| indices.get(i))
                .is_none_or(|&i| slot(c, full) != Some(i))
    })
}

/// A structural equality key only. Its columns name positions, not SQL identifiers.
pub fn canonical(p: &LogicalPlan) -> Option<LogicalPlan> {
    let input_schema = match p {
        LogicalPlan::TableScan(s) if s.limit.is_none() => scan_schema(s),
        LogicalPlan::Values { rows, .. } if rows.iter().flatten().any(is_repr_sensitive) => {
            return None;
        }
        LogicalPlan::CteRef { id, schema } => {
            let mut schema = schema.clone();
            for (i, f) in schema.fields.iter_mut().enumerate() {
                f.id = ColumnId((i + 1) as u32);
                f.name.clear();
            }
            return Some(LogicalPlan::CteRef { id: *id, schema });
        }
        LogicalPlan::Values { schema, rows } => {
            let mut schema = schema.clone();
            for (i, f) in schema.fields.iter_mut().enumerate() {
                f.id = ColumnId((i + 1) as u32);
                f.name.clear();
            }
            return Some(LogicalPlan::Values {
                schema,
                rows: rows.clone(),
            });
        }
        LogicalPlan::WithCtes { .. } => return None,
        LogicalPlan::Aggregate { default_groups, .. }
            if default_groups.iter().flatten().any(is_repr_sensitive) =>
        {
            return None;
        }
        LogicalPlan::Limit { input, .. }
            if matches!(&**input, LogicalPlan::Values { .. })
                || matches!(&**input, LogicalPlan::Sort { input, exprs } if orders_full_rows(exprs, &input.schema())) =>
        {
            input.schema()
        }
        LogicalPlan::Sort { input, .. } => input.schema(),
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Project { input, .. }
        | LogicalPlan::Aggregate { input, .. }
        | LogicalPlan::Window { input, .. } => input.schema(),
        LogicalPlan::Join { left, right, .. } => left.schema().merge(&right.schema()),
        LogicalPlan::Union { .. } => Schema::empty(),
        _ => return None,
    };
    let children = p
        .children()
        .into_iter()
        .map(canonical)
        .collect::<Option<Vec<_>>>()?;
    let mut key = p.with_new_children(children).ok()?;
    if let LogicalPlan::Join {
        kind, condition, ..
    } = &mut key
    {
        let LogicalPlan::Join { left, right, .. } = p else {
            unreachable!()
        };
        let (ls, rs) = (left.schema(), right.schema());
        match kind {
            goose_ir::JoinKind::Regular(_) => {}
            goose_ir::JoinKind::Asof(spec) => {
                spec.left_time = canonical_expr(&spec.left_time, &ls)?;
                spec.right_time = canonical_expr(&spec.right_time, &rs)?;
            }
            goose_ir::JoinKind::MarkIn(spec) => {
                spec.left_expr = canonical_expr(&spec.left_expr, &ls)?;
                spec.right_expr = canonical_expr(&spec.right_expr, &rs)?;
            }
        }
        if let Some(e) = condition {
            *e = canonical_expr(e, &input_schema)?;
        }
    } else {
        let index = std::cell::LazyCell::new(|| SchemaSlotIndex::new(&input_schema));
        key = transform_plan_exprs_opt(key, &mut |e| {
            canonical_expr_with_index(&e, &index).map(Transformed::yes)
        })?
        .data;
    }
    if let LogicalPlan::TableScan(s) = &mut key {
        for (i, f) in s.schema.fields.iter_mut().enumerate() {
            f.id = ColumnId((i + 1) as u32);
        }
        return Some(key);
    }
    let schema = match &mut key {
        LogicalPlan::Project { schema, .. }
        | LogicalPlan::Aggregate { schema, .. }
        | LogicalPlan::Window { schema, .. }
        | LogicalPlan::Join { schema, .. }
        | LogicalPlan::Union { schema, .. } => schema,
        _ => return Some(key),
    };
    for (i, f) in schema.fields.iter_mut().enumerate() {
        f.id = ColumnId((i + 1) as u32);
        f.name.clear();
    }
    Some(key)
}
pub fn total(e: &Expr, s: &Schema) -> bool {
    goose_function::expr_is_infallible(e, Some(s))
}

fn unique_bound_slot_all_bound(schema: &Schema, id: ColumnId) -> Result<Option<usize>, ()> {
    let mut found = None;
    for (i, f) in schema.fields.iter().enumerate() {
        if f.id == id {
            if found.is_some() {
                return Err(());
            }
            found = Some(i);
        }
    }
    Ok(found)
}

#[stacksafe::stacksafe]
fn try_split_simple_bound_equi_join_rec(
    cur: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
    require_same_type: bool,
    out: &mut Option<&mut Vec<(Expr, Expr)>>,
) -> bool {
    let Expr::BinaryExpr {
        left,
        op,
        right,
        data_type,
    } = cur
    else {
        return false;
    };
    if !matches!(
        data_type,
        goose_ir::DataType::Boolean | goose_ir::DataType::Null
    ) {
        return false;
    }
    match op {
        goose_ir::BinaryOp::And => {
            try_split_simple_bound_equi_join_rec(
                left,
                left_schema,
                right_schema,
                require_same_type,
                out,
            ) && try_split_simple_bound_equi_join_rec(
                right,
                left_schema,
                right_schema,
                require_same_type,
                out,
            )
        }
        goose_ir::BinaryOp::Eq => {
            let (Expr::Column { id: lid, .. }, Expr::Column { id: rid, .. }) =
                (left.as_ref(), right.as_ref())
            else {
                return false;
            };
            if !lid.is_bound() || !rid.is_bound() {
                return false;
            }
            let Ok(ll) = unique_bound_slot_all_bound(left_schema, *lid) else {
                return false;
            };
            let Ok(lr) = unique_bound_slot_all_bound(right_schema, *lid) else {
                return false;
            };
            let Ok(rl) = unique_bound_slot_all_bound(left_schema, *rid) else {
                return false;
            };
            let Ok(rr) = unique_bound_slot_all_bound(right_schema, *rid) else {
                return false;
            };
            let (li, ri, a, b) = match (ll, lr, rl, rr) {
                (Some(li), None, None, Some(ri)) => (li, ri, left.as_ref(), right.as_ref()),
                (None, Some(ri), Some(li), None) => (li, ri, right.as_ref(), left.as_ref()),
                _ => return false,
            };
            let ta = &left_schema.fields[li].data_type;
            let tb = &right_schema.fields[ri].data_type;
            let type_ok = if require_same_type {
                ta == tb
            } else {
                ta == tb || (ta.is_numeric() && tb.is_numeric())
            };
            if !type_ok {
                return false;
            }
            if let Some(vec) = out.as_deref_mut() {
                vec.push((a.clone(), b.clone()));
            }
            true
        }
        _ => false,
    }
}

fn try_split_simple_bound_equi_join(
    cond: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
    require_same_type: bool,
) -> Option<Vec<(Expr, Expr)>> {
    if !left_schema.fields.iter().all(|f| f.id.is_bound())
        || !right_schema.fields.iter().all(|f| f.id.is_bound())
    {
        return None;
    }
    let mut on = Vec::new();
    let ok = try_split_simple_bound_equi_join_rec(
        cond,
        left_schema,
        right_schema,
        require_same_type,
        &mut Some(&mut on),
    );
    ok.then_some(on)
}

pub(crate) fn is_simple_bound_equi_join_safe(
    cond: &Expr,
    left_schema: &Schema,
    right_schema: &Schema,
    require_same_type: bool,
) -> bool {
    if !left_schema.fields.iter().all(|f| f.id.is_bound())
        || !right_schema.fields.iter().all(|f| f.id.is_bound())
    {
        return false;
    }
    try_split_simple_bound_equi_join_rec(
        cond,
        left_schema,
        right_schema,
        require_same_type,
        &mut None,
    )
}

pub fn split_join_condition_infallible(
    condition: Option<&Expr>,
    left_schema: &Schema,
    right_schema: &Schema,
) -> (Vec<(Expr, Expr)>, Option<Expr>) {
    let Some(cond) = condition else {
        return (Vec::new(), None);
    };
    if let Some(on) = try_split_simple_bound_equi_join(cond, left_schema, right_schema, false) {
        return (on, None);
    }
    let merged = left_schema.merge(right_schema);
    goose_ir::split_join_condition_with(Some(cond), left_schema, right_schema, |c| {
        c.is_deterministic_scalar() && total(c, &merged)
    })
}

/// Physical length metric implied by a `LENGTH`/`OCTET_LENGTH` call over `Utf8` or `Binary`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LengthKind {
    Byte,
    Char,
}

/// Classifies a `LENGTH(col)` or `OCTET_LENGTH(col)` call over a `Utf8`/`Binary` column
/// resolved by `resolve_col` into `(resolved_col, LengthKind)`.
pub(crate) fn classify_length_call<'a, T>(
    expr: &Expr,
    mut resolve_col: impl FnMut(&Expr) -> Option<(T, &'a DataType)>,
) -> Option<(T, LengthKind)> {
    let Expr::ScalarFunction {
        func,
        args,
        data_type,
    } = expr
    else {
        return None;
    };
    if (*data_type != DataType::Int32 && *data_type != DataType::Null) || args.len() != 1 {
        return None;
    }
    let (col, dt) = resolve_col(&args[0])?;
    let kind = match (func, dt) {
        (ScalarFunc::OctetLength, DataType::Utf8 | DataType::Binary)
        | (ScalarFunc::Length, DataType::Binary) => LengthKind::Byte,
        (ScalarFunc::Length, DataType::Utf8) => LengthKind::Char,
        _ => return None,
    };
    Some((col, kind))
}

/// Returns `true` when `expr` is an empty `Utf8` or `Binary` literal matching `col_dt`.
pub(crate) fn is_empty_string_or_binary_literal(expr: &Expr, col_dt: &DataType) -> bool {
    match (col_dt, expr) {
        (DataType::Utf8, Expr::Literal(ScalarValue::Utf8(s))) => s.is_empty(),
        (DataType::Binary, Expr::Literal(ScalarValue::Binary(b))) => b.is_empty(),
        _ => false,
    }
}

/// Classifies a comparison between a `Utf8`/`Binary` column (resolved by `resolve_col`) and
/// an empty literal (`''` / `X''`), returning `(resolved_col, normalized_op)` with the column
/// oriented on the left-hand side.
pub(crate) fn classify_empty_literal_cmp<'a, T>(
    left: &Expr,
    op: BinaryOp,
    right: &Expr,
    mut resolve_col: impl FnMut(&Expr) -> Option<(T, &'a DataType)>,
) -> Option<(T, BinaryOp)> {
    if !op.is_comparison() {
        return None;
    }
    if let Some((col, dt)) = resolve_col(left)
        && is_empty_string_or_binary_literal(right, dt)
    {
        return Some((col, op));
    }
    if let Some((col, dt)) = resolve_col(right)
        && is_empty_string_or_binary_literal(left, dt)
    {
        return Some((col, op.flip_comparison()?));
    }
    None
}

/// Target column identity and optional qualifier override for scan `ColumnId` rebasing.
#[derive(Clone)]
pub(crate) struct ColumnRebind {
    pub(crate) new_id: ColumnId,
    /// `Some(q)` sets `field.qualifier = q` (and updates qualified `Expr::Column`s);
    /// `None` leaves existing qualifiers unchanged.
    pub(crate) new_qualifier: Option<Option<String>>,
}

/// How [`rebase_scan_columns`] handles a [`LogicalPlan::Project`] node below a filter or root.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum RebaseProjectPolicy {
    /// Rebind the `Project`'s output schema in place (for alias-view elimination).
    RebindOutputOnly,
    /// Push rebasing through a monotonic column-identity `Project` all the way to a `TableScan`
    /// (for CTE scan inlining).
    PushIntoScan,
}

pub(crate) fn rebind_columns(expr: &mut Expr, bindings: &HashMap<ColumnId, ColumnRebind>) {
    rebind_expr_ids(expr, |id| {
        bindings
            .get(&id)
            .map(|rb| (rb.new_id, rb.new_qualifier.clone()))
    });
}

/// Pushes fresh SSA [`ColumnId`] and optional qualifier bindings down onto a `Filter*` +
/// `Project` / `TableScan` producer while keeping pushed scan filters and residual predicates
/// synchronized. Shared by `RedundantElimination` and `InlineCte`.
#[stacksafe::stacksafe]
pub(crate) fn rebase_scan_columns(
    plan: &mut LogicalPlan,
    source: &Schema,
    bindings: &HashMap<ColumnId, ColumnRebind>,
    project_policy: RebaseProjectPolicy,
) -> bool {
    let rebind_schema = |schema: &mut Schema| {
        for field in &mut schema.fields {
            if let Some(rb) = bindings.get(&field.column_id()) {
                field.id = rb.new_id;
                if let Some(ref qual) = rb.new_qualifier {
                    field.qualifier = qual.clone();
                }
            }
        }
    };
    let no_id_collision = |schema: &Schema| {
        bindings
            .values()
            .all(|rb| bindings.contains_key(&rb.new_id) || schema.index_of_id(rb.new_id).is_none())
    };
    match plan {
        LogicalPlan::Filter { input, predicate } => {
            if predicate.contains_subquery()
                || !rebase_scan_columns(input, source, bindings, project_policy)
            {
                return false;
            }
            rebind_columns(predicate, bindings);
            true
        }
        LogicalPlan::TableScan(scan) => {
            if scan.projected_schema() != *source
                || !scan.scan_fields.is_empty()
                || !scan.filter_scan_fields.is_empty()
                || scan.filters.iter().any(Expr::contains_subquery)
                || scan.schema.fields.iter().any(|f| !f.column_id().is_bound())
                || !no_id_collision(&scan.schema)
            {
                return false;
            }
            rebind_schema(&mut scan.schema);
            for predicate in &mut scan.filters {
                rebind_columns(predicate, bindings);
            }
            true
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => match project_policy {
            RebaseProjectPolicy::RebindOutputOnly => {
                if *schema != *source || !no_id_collision(schema) {
                    return false;
                }
                rebind_schema(schema);
                true
            }
            RebaseProjectPolicy::PushIntoScan => {
                if *schema != *source || exprs.len() != schema.len() {
                    return false;
                }
                let input_schema = input.schema_ref().into_owned();
                if exprs.len() > input_schema.len() {
                    return false;
                }
                let mut inner_bindings = HashMap::with_capacity(exprs.len());
                let mut next = 0;
                for (expr, out_field) in exprs.iter().zip(&schema.fields) {
                    let Some(in_slot) = goose_ir::properties::column_slot(expr, &input_schema)
                    else {
                        return false;
                    };
                    let in_field = input_schema.field(in_slot);
                    let Some(target_binding) = bindings.get(&out_field.column_id()) else {
                        return false;
                    };
                    if in_slot < next
                        || in_field.name != out_field.name
                        || in_field.data_type != out_field.data_type
                        || in_field.nullable != out_field.nullable
                        || !in_field.column_id().is_bound()
                        || inner_bindings
                            .insert(in_field.column_id(), target_binding.clone())
                            .is_some()
                    {
                        return false;
                    }
                    next = in_slot + 1;
                }
                if !rebase_scan_columns(input, &input_schema, &inner_bindings, project_policy) {
                    return false;
                }
                for expr in exprs.iter_mut() {
                    rebind_columns(expr, &inner_bindings);
                }
                rebind_schema(schema);
                true
            }
        },
        _ => false,
    }
}
