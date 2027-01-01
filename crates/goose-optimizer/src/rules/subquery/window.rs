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

//! Share aggregate inputs when a scalar subquery can use a whole-partition window.
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::properties::is_substitutable_eq_type;
use goose_ir::scalar_fn;
use goose_ir::split_conjunction_ref;

use crate::rules::constant_folding::fold_expr;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::bind_outer;
use crate::rules::subquery::correlation_key;
use crate::rules::subquery::has_parent_reference;
use crate::support::bindings::canonical;
use crate::support::bindings::map_columns;
use crate::support::bindings::resolved_col_ref;
use crate::support::bindings::same_in_schema;
use crate::support::bindings::slot;
use crate::support::bindings::total;

// Translate the scalar's projection chain into one expression over its aggregate row.
fn scalar_aggregate(mut plan: &LogicalPlan) -> Option<(&LogicalPlan, Expr)> {
    let schema = plan.schema();
    let [field] = schema.fields.as_slice() else {
        return None;
    };
    let mut value = col_ref(field);
    while let LogicalPlan::Project {
        input,
        exprs,
        schema,
    } = plan
    {
        // Inlining a lower projection may skip a value under CASE or TRY.
        let direct = exprs.len() == 1 && slot(&value, schema) == Some(0);
        if !exprs
            .iter()
            .all(|e| e.is_deterministic_scalar() && (direct || total(e, &input.schema_ref())))
        {
            return None;
        }
        value = map_columns(&value, |c| Some(exprs.get(slot(c, schema)?)?.clone()))?;
        plan = input;
    }
    matches!(plan, LogicalPlan::Aggregate { group_exprs, grouping_sets, default_groups, .. }
        if group_exprs.is_empty() && grouping_sets.is_empty() && default_groups.is_empty())
    .then_some((plan, value))
}

impl Rewrite<'_> {
    fn append_windows(
        &mut self,
        input: &mut LogicalPlan,
        windows: Vec<WindowExpr>,
        project: impl FnOnce(&[Field]) -> Option<Expr>,
    ) -> Option<Expr> {
        let names: Vec<_> = windows.iter().map(|_| self.fresh()).collect();
        let source = input.schema_ref();
        let mut schema = WindowExpr::stage_schema(&windows, &names, None, &source).ok()?;
        let outputs = &mut schema.fields[source.len()..];
        for field in &mut *outputs {
            field.id = next_column_id();
        }
        // Resolve the entire projection before committing any change to the input.
        let value = project(outputs)?;
        *input = LogicalPlan::Window {
            input: Box::new(input.take()),
            window_exprs: windows,
            partition_limit: None,
            schema,
        };
        Some(value)
    }

    pub(crate) fn scalar_window(
        &mut self,
        outer: &mut LogicalPlan,
        subquery: &LogicalPlan,
    ) -> Option<Expr> {
        let (aggregate, post) = scalar_aggregate(subquery)?;
        let LogicalPlan::Aggregate {
            input: scalar_input,
            aggr_exprs,
            schema: scalar_schema,
            ..
        } = aggregate
        else {
            return None;
        };
        let post = fold_expr(post, scalar_schema).ok()?.data;
        if aggr_exprs.is_empty() || aggr_exprs.len() != scalar_schema.len() {
            return None;
        }
        let is_count = |i: usize| {
            matches!(
                aggr_exprs[i],
                Expr::Aggregate {
                    func: AggFunc::Count,
                    ..
                }
            )
        };
        let correlated = has_parent_reference(aggregate);
        if !correlated && !total(&post, scalar_schema) {
            // The scalar still evaluates one row when the shared input is empty.
            // A window produces no rows then, so prove we cannot hide an error.
            let empty = map_columns(&post, |c| {
                let i = slot(c, scalar_schema)?;
                if is_count(i) {
                    Some(lit(0i64))
                } else {
                    Some(lit(ScalarValue::Null(
                        scalar_schema.field(i).data_type.clone(),
                    )))
                }
            })?;
            let folded = fold_expr(empty, &Schema::empty()).ok()?;
            if !total(&folded.data, &Schema::empty()) {
                return None;
            }
        }
        let project = |outputs: &[Field]| {
            map_columns(&post, |c| {
                let i = slot(c, scalar_schema)?;
                let field = outputs.get(i)?;
                let value = col_ref(field);
                // SUM of partial counts is nullable in the window schema.
                if field.nullable && is_count(i) {
                    Some(scalar_fn(ScalarFunc::Coalesce, vec![value, lit(0i64)]))
                } else {
                    Some(value)
                }
            })
        };
        let LogicalPlan::Aggregate {
            input: group_input,
            group_exprs,
            grouping_sets,
            aggr_exprs: grouped,
            default_groups,
            schema,
        } = outer
        else {
            return self.row_windows(outer, scalar_input, aggr_exprs, correlated, project);
        };
        if correlated
            || group_exprs.is_empty()
            || !grouping_sets.is_empty()
            || !default_groups.is_empty()
            || !repeatable_input(group_input)
            || !repeatable_input(scalar_input)
            || canonical(group_input)? != canonical(scalar_input)?
        {
            return None;
        }
        // Both aggregates read the same bag. The group result has already checked each
        // partial value. Regroup exact sums/extrema without changing their SQL type.
        let group_source = group_input.schema();
        let scalar_source = scalar_input.schema();
        let mut windows = Vec::with_capacity(aggr_exprs.len());
        for agg in aggr_exprs {
            let translated = map_columns(agg, |c| {
                resolved_col_ref(&group_source, slot(c, &scalar_source)?)
            })?;
            let idx = grouped
                .iter()
                .position(|a| same_in_schema(a, &translated, &group_source))?;
            let mut window = aggregate_window(&translated)?;
            window.func = match window.func {
                WindowFunc::Count => WindowFunc::Sum,
                WindowFunc::Sum | WindowFunc::Min | WindowFunc::Max => window.func,
                _ => return None,
            };
            window.args = vec![col_ref(schema.fields.get(group_exprs.len() + idx)?)];
            // The matching partial already applied its FILTER.
            window.filter = None;
            windows.push(window);
        }
        self.append_windows(outer, windows, project)
    }
}

fn aggregate_window(agg: &Expr) -> Option<WindowExpr> {
    let Expr::Aggregate {
        func,
        args,
        distinct: false,
        ignore_nulls: false,
        limit: None,
        order_by,
        filter,
        data_type,
    } = agg
    else {
        return None;
    };
    if !order_by.is_empty()
        || args
            .iter()
            .any(|a| a.get_type().is_float() || a.get_type() == DataType::Variant)
    {
        return None;
    }
    let func = match func {
        AggFunc::Count => WindowFunc::Count,
        AggFunc::Sum if data_type.is_integer() || matches!(data_type, DataType::Decimal(..)) => {
            WindowFunc::Sum
        }
        AggFunc::Min => WindowFunc::Min,
        AggFunc::Max => WindowFunc::Max,
        // Integer AVG uses different accumulators in grouped and window execution.
        AggFunc::Avg if matches!(args.first()?.get_type(), DataType::Decimal(..)) => {
            WindowFunc::Avg
        }
        AggFunc::StddevSampCentered => WindowFunc::StddevSamp,
        _ => return None,
    };
    let mut window = row_window(func, args.clone(), vec![], data_type.clone());
    window.filter = filter.clone();
    Some(window)
}

// A bag of inner joins and predicates. Alias nodes are relation boundaries: their
// output IDs and positions, not the spelling of column names, define the binding.
#[derive(Default)]
struct JoinBag<'a> {
    inputs: Vec<&'a LogicalPlan>,
    predicates: Vec<&'a Expr>,
}

impl<'a> JoinBag<'a> {
    fn collect(&mut self, plan: &'a LogicalPlan) -> Option<()> {
        match plan {
            LogicalPlan::Join {
                kind: goose_ir::JoinKind::Regular(JoinType::Cross | JoinType::Inner),
                left,
                right,
                condition,
                schema,
            } => {
                if schema != &left.schema().merge(&right.schema()) {
                    return None;
                }
                self.collect(left)?;
                self.collect(right)?;
                if let Some(cond) = condition {
                    self.predicates.extend(split_conjunction_ref(cond));
                }
            }
            LogicalPlan::Filter { input, predicate } => {
                self.collect(input)?;
                self.predicates.extend(split_conjunction_ref(predicate));
            }
            LogicalPlan::TableScan(_) | LogicalPlan::CteRef { .. } => self.inputs.push(plan),
            _ => return None,
        }
        Some(())
    }
}

fn same_equality(expr: &Expr, a: &Expr, b: &Expr, schema: &Schema) -> bool {
    let same = |l: &Expr, r: &Expr| same_in_schema(l, a, schema) && same_in_schema(r, b, schema);
    matches!(expr, Expr::BinaryExpr { left, right, op: BinaryOp::Eq, .. } if same(left, right) || same(right, left))
}

fn bound_column<'a>(c: &Expr, schema: &'a Schema) -> Option<&'a goose_ir::Field> {
    let Expr::Column { id, .. } = c else {
        return None;
    };
    let field = schema.fields.get(slot(c, schema)?)?;
    (id.is_bound() && field.id == *id).then_some(field)
}

fn row_window(
    func: WindowFunc,
    args: Vec<Expr>,
    partition_by: Vec<Expr>,
    data_type: DataType,
) -> WindowExpr {
    WindowExpr {
        func,
        args,
        partition_by,
        data_type,
        order_by: Vec::new(),
        frame: None,
        filter: None,
        ignore_nulls: false,
    }
}

impl Rewrite<'_> {
    fn row_windows(
        &mut self,
        outer: &mut LogicalPlan,
        input: &LogicalPlan,
        aggr_exprs: &[Expr],
        correlated: bool,
        project: impl FnOnce(&[Field]) -> Option<Expr>,
    ) -> Option<Expr> {
        let mut inner = JoinBag::default();
        inner.collect(input)?;
        let mut outer_bag = JoinBag::default();
        outer_bag.collect(outer)?;
        let mut mapping = HashMap::new();
        let mut matched = HashSet::new();
        let outer_keys = outer_bag
            .inputs
            .iter()
            .map(|p| canonical(p))
            .collect::<Option<Vec<_>>>()?;
        for source in inner.inputs {
            if !repeatable_input(source) {
                return None;
            }
            let key = canonical(source)?;
            let mut matches = outer_keys.iter().enumerate().filter(|(_, k)| **k == key);
            let (i, _) = matches.next()?;
            if matches.next().is_some() || !matched.insert(i) {
                return None;
            }
            let schema = outer_bag.inputs[i].schema();
            for (from, to) in source.schema().fields.iter().zip(&schema.fields) {
                if !from.id.is_bound()
                    || !to.id.is_bound()
                    || from.data_type != to.data_type
                    || mapping.insert(from.id, col_ref(to)).is_some()
                {
                    return None;
                }
            }
        }
        let remap = |expr: &Expr| {
            map_columns(expr, |c| match c {
                Expr::Column { id, .. } => mapping.get(id).cloned(),
                _ => None,
            })
        };
        let os = outer.schema();
        let normalize = |expr: &Expr| map_columns(expr, |c| Some(col_ref(bound_column(c, &os)?)));
        // This rule runs before ConstantFolding. A literal cast is fallible until it folds; one
        // that cannot be evaluated stays in place and keeps its error.
        let fold = |expr: Expr| fold_expr(expr, &os).ok().map(|folded| folded.data);
        let safe = |e: &Expr| goose_function::expr_properties(e, Some(&os)).can_speculate();
        let outer_predicates = outer_bag
            .predicates
            .iter()
            .map(|p| fold(normalize(p)?))
            .collect::<Option<Vec<_>>>()?;
        if !outer_predicates.iter().all(safe) {
            return None;
        }
        let mut partition = vec![];
        let mut filters = vec![];
        let mut shared = Vec::new();
        for p in &inner.predicates {
            if let Some((outer_key, op, inner_key)) = correlation_key(p) {
                let outer_key = normalize(&bind_outer(outer_key).ok()?)?;
                let key = remap(&inner_key)?;
                let i = slot(&key, &os)?;
                if !is_substitutable_eq_type(&os.field(i).data_type)
                    || outer_key.get_type() != key.get_type()
                    || bound_column(&outer_key, &os).is_none()
                    || (!same_in_schema(&key, &outer_key, &os)
                        && !outer_predicates
                            .iter()
                            .any(|p| same_equality(p, &key, &outer_key, &os)))
                {
                    return None;
                }
                if op == BinaryOp::Eq && os.field(i).nullable {
                    filters.push(goose_ir::is_not_null(key.clone()));
                }
                partition.push(key);
            } else {
                let p = fold(remap(p)?)?;
                if !safe(&p) {
                    return None;
                }
                if outer_predicates
                    .iter()
                    .any(|other| same_in_schema(other, &p, &os))
                {
                    shared.push(p);
                } else {
                    filters.push(p);
                }
            }
        }
        if correlated && partition.is_empty() {
            return None;
        }
        let mut windows = Vec::with_capacity(aggr_exprs.len());
        for agg in aggr_exprs {
            let mut window = aggregate_window(&remap(agg)?)?;
            if !window.args.iter().all(safe) {
                return None;
            }
            let mut terms = filters.clone();
            if let Some(f) = window.filter.take() {
                let f = fold(*f)?;
                if !safe(&f) {
                    return None;
                }
                terms.push(f);
            }
            window.filter = combine_conjunction(terms).map(Box::new);
            windows.push(window);
        }
        // Every extra outer predicate must keep or discard the *whole* common
        // partition for each combination of additional dimension rows.
        let extra = outer_bag
            .inputs
            .iter()
            .enumerate()
            .filter(|(i, _)| !matched.contains(i))
            .map(|(_, p)| p.schema())
            .collect::<Vec<_>>();
        for p in &outer_predicates {
            if !shared.iter().any(|other| same_in_schema(other, p, &os)) {
                if !correlated {
                    return None;
                }
                map_columns(p, |c| {
                    (partition.iter().any(|key| same_in_schema(key, c, &os))
                        || extra.iter().any(|s| bound_column(c, s).is_some()))
                    .then(|| c.clone())
                })?;
            }
        }
        // Global windows require the same input bag, even when it is empty.
        if !correlated {
            if !extra.is_empty() || !filters.is_empty() {
                return None;
            }
            return self.append_windows(outer, windows, project);
        }
        let mut candidate = outer.clone();
        if !extra.is_empty()
            && windows
                .iter()
                .any(|w| !matches!(w.func, WindowFunc::Min | WindowFunc::Max))
        {
            // Repeated dimension rows multiply SUM and COUNT and can change the
            // rounding of AVG. An ordinal distinguishes their original identities.
            let [dim] = extra.as_slice() else {
                return None;
            };
            let own = outer_predicates
                .iter()
                .filter(|p| map_columns(p, |c| bound_column(c, dim).map(|_| c.clone())).is_some())
                .cloned()
                .collect();
            partition.push(self.tag_dimension(&mut candidate, dim, own)?);
        }
        for window in &mut windows {
            window.partition_by.clone_from(&partition);
        }
        let post = self.append_windows(&mut candidate, windows, project)?;
        *outer = candidate;
        Some(post)
    }

    fn tag_dimension(
        &mut self,
        plan: &mut LogicalPlan,
        dim: &Schema,
        predicates: Vec<Expr>,
    ) -> Option<Expr> {
        match plan {
            LogicalPlan::Filter { input, .. } => self.tag_dimension(input, dim, predicates),
            LogicalPlan::Join {
                left,
                right,
                schema,
                ..
            } => {
                let id = dim.fields.first()?.id.bound()?;
                let branch = if left.schema().fields.iter().any(|f| f.id == id) {
                    &mut *left
                } else {
                    &mut *right
                };
                let ordinal = self.tag_dimension(branch, dim, predicates)?;
                *schema = left.schema().merge(&right.schema());
                Some(ordinal)
            }
            _ if plan.schema() == *dim => {
                *plan = crate::support::bindings::wrap_filter(plan.take(), predicates);
                let ordinal = row_window(WindowFunc::RowNumber, vec![], vec![], DataType::Int64);
                self.append_windows(plan, vec![ordinal], |fields| Some(col_ref(fields.first()?)))
            }
            _ => None,
        }
    }
}

// Materializing two independent ordinal or truncated subqueries can produce
// different bags even when their typed plans compare equal.
fn repeatable_input(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => scan.limit.is_none(),
        LogicalPlan::CteRef { .. } | LogicalPlan::Values { .. } => true,
        LogicalPlan::Filter { input, .. } | LogicalPlan::Project { input, .. } => {
            repeatable_input(input)
        }
        LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Cross | JoinType::Inner),
            ..
        } => repeatable_input(left) && repeatable_input(right),
        _ => false,
    }
}
