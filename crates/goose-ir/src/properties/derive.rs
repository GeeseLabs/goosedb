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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use crate::AggFunc;
use crate::AsofJoinType;
use crate::DataType;
use crate::Expr;
use crate::JoinKind;
use crate::JoinType;
use crate::LogicalPlan;
use crate::Schema;
use crate::WindowExpr;
use crate::WindowFunc;
use crate::domain::ProvenDomain;
use crate::properties::LogicalProperties;
use crate::properties::OrderKey;
use crate::properties::SchemaSlotIndex;
use crate::properties::bounds;
use crate::properties::column_slot;
use crate::properties::equal_slots;
use crate::properties::expression_constant;
use crate::properties::is_substitutable_eq_type;
use crate::properties::multiplicity;
use crate::properties::projected_slots;
#[cfg(feature = "test-utils")]
use crate::properties::test_utils::TEST_DERIVE_NODES;

impl LogicalProperties {
    pub fn derive(plan: &LogicalPlan) -> Self {
        Self::derive_in(
            plan,
            &HashMap::new(),
            &mut HashMap::new(),
            &mut HashMap::new(),
            &mut HashSet::new(),
            0,
        )
    }

    #[cfg(feature = "test-utils")]
    pub fn with_ctes(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> Self {
        Self::derive_in(
            plan,
            ctes,
            &mut HashMap::new(),
            &mut HashMap::new(),
            &mut HashSet::new(),
            0,
        )
    }

    pub fn in_scope(plan: &LogicalPlan, scope: &HashMap<u64, Self>) -> Self {
        Self::derive_in(
            plan,
            &HashMap::new(),
            &mut scope.clone(),
            &mut HashMap::new(),
            &mut HashSet::new(),
            0,
        )
    }

    pub fn in_scope_mut(plan: &LogicalPlan, scope: &mut HashMap<u64, Self>) -> Self {
        Self::derive_in(
            plan,
            &HashMap::new(),
            scope,
            &mut HashMap::new(),
            &mut HashSet::new(),
            0,
        )
    }

    #[stacksafe::stacksafe]
    fn derive_in(
        plan: &LogicalPlan,
        ctes: &HashMap<u64, LogicalPlan>,
        scoped: &mut HashMap<u64, Self>,
        cte_cache: &mut HashMap<u64, Self>,
        visiting: &mut HashSet<u64>,
        shadow_depth: usize,
    ) -> Self {
        #[cfg(feature = "test-utils")]
        TEST_DERIVE_NODES.set(TEST_DERIVE_NODES.get() + 1);
        match plan {
            LogicalPlan::CteRef { id, schema } => {
                if let Some(p) = scoped.get(id) {
                    return p.for_cte_consumer(schema);
                }
                if shadow_depth == 0
                    && let Some(p) = cte_cache.get(id)
                {
                    return p.for_cte_consumer(schema);
                }
                if visiting.contains(id) {
                    // Unknown for recursive references, including malformed cyclic IR.
                    return Self::default().for_cte_consumer(schema);
                }
                let p = if let Some(def) = ctes.get(id) {
                    visiting.insert(*id);
                    let p = Self::derive_in(def, ctes, scoped, cte_cache, visiting, shadow_depth);
                    visiting.remove(id);
                    if shadow_depth == 0 {
                        cte_cache.insert(*id, p.clone());
                    }
                    p
                } else {
                    Self::default()
                };
                p.for_cte_consumer(schema)
            }
            LogicalPlan::WithCtes { ctes: defs, body } => {
                let mut restore = Vec::with_capacity(defs.len());
                let mut safe = true;
                let inner_shadow = shadow_depth + 1;
                for def in defs {
                    restore.push((def.id, scoped.insert(def.id, Self::default())));
                    let p =
                        Self::derive_in(&def.plan, ctes, scoped, cte_cache, visiting, inner_shadow);
                    safe &= p.infallible;
                    scoped.insert(def.id, p);
                }
                let mut p = Self::derive_in(body, ctes, scoped, cte_cache, visiting, inner_shadow);
                p.infallible &= safe;
                for (id, previous) in restore.into_iter().rev() {
                    if let Some(previous) = previous {
                        scoped.insert(id, previous);
                    } else {
                        scoped.remove(&id);
                    }
                }
                p
            }
            _ => Self::from_children(
                plan,
                plan.children()
                    .into_iter()
                    .map(|child| {
                        Self::derive_in(child, ctes, scoped, cte_cache, visiting, shadow_depth)
                    })
                    .collect(),
            ),
        }
    }

    /// Derive one node using facts in child order. CTE references are resolved by the caller.
    pub fn from_children(plan: &LogicalPlan, children: Vec<Self>) -> Self {
        let schemas: Vec<_> = children.iter().map_while(|p| p.schema.clone()).collect();
        let refs: Vec<_> = schemas.iter().map(Arc::as_ref).collect();
        Self::from_children_with_schemas(plan, children, &refs)
    }

    /// Derive one node using precomputed child schemas and a precomputed output `Arc<Schema>`,
    /// avoiding any redundant `plan.schema()` / `TableScanSpec::projected_schema()` allocation.
    pub fn from_children_with_output_schema(
        plan: &LogicalPlan,
        children: Vec<Self>,
        input_schemas: &[&Schema],
        out_schema: Arc<Schema>,
    ) -> Self {
        let safe = children.iter().all(|p| p.infallible);
        Self::derive_node(
            plan,
            children.into_iter().map(Cow::Owned),
            safe,
            input_schemas,
            out_schema,
        )
    }

    /// Derive one node from shared [`Arc<LogicalProperties>`] children without cloning child
    /// property collections on non-passthrough operators.
    pub fn from_shared(plan: &LogicalPlan, children: &[Arc<Self>]) -> Self {
        let schemas: Vec<_> = children.iter().map_while(|p| p.schema.clone()).collect();
        let refs: Vec<_> = schemas.iter().map(Arc::as_ref).collect();
        Self::from_shared_with_schemas(plan, children, &refs)
    }

    /// Derive one node from shared [`Arc<LogicalProperties>`] children and precomputed input
    /// schemas.
    pub fn from_shared_with_schemas(
        plan: &LogicalPlan,
        children: &[Arc<Self>],
        input_schemas: &[&Schema],
    ) -> Self {
        let schema = output_schema(
            plan,
            children.last().and_then(|p| p.schema.as_ref()),
            input_schemas.first().copied(),
        );
        Self::from_shared_children(plan, children, input_schemas, schema)
    }

    pub fn from_shared_children(
        plan: &LogicalPlan,
        children: &[Arc<Self>],
        input_schemas: &[&Schema],
        out_schema: Arc<Schema>,
    ) -> Self {
        let safe = children.iter().all(|p| p.infallible);
        let inputs = children.iter().map(|p| Cow::Borrowed(p.as_ref()));
        Self::derive_node(plan, inputs, safe, input_schemas, out_schema)
    }

    // Pass-through operators need independent output facts. Operators that build a
    // new result can read cached inputs directly without copying their collections.
    fn derive_node<'p>(
        plan: &LogicalPlan,
        children: impl Iterator<Item = Cow<'p, Self>>,
        children_infallible: bool,
        input_schemas: &[&Schema],
        out_schema: Arc<Schema>,
    ) -> Self {
        let safe = children_infallible && node_is_infallible(plan, input_schemas);
        let mut facts = Self::from_inputs(plan, children, input_schemas);
        facts.schema = Some(out_schema);
        facts.infallible = safe;
        facts
    }

    /// Derive one node using precomputed child schemas so pass-through nodes (`Sort`, `Filter`,
    /// `Distinct`) never recursively walk down to a leaf to recompute `input.schema()`.
    pub fn from_children_with_schemas(
        plan: &LogicalPlan,
        children: Vec<Self>,
        input_schemas: &[&Schema],
    ) -> Self {
        let schema = output_schema(
            plan,
            children.last().and_then(|p| p.schema.as_ref()),
            input_schemas.first().copied(),
        );
        Self::from_children_with_output_schema(plan, children, input_schemas, schema)
    }

    fn from_inputs<'a, 'p>(
        plan: &'a LogicalPlan,
        mut children: impl Iterator<Item = Cow<'p, Self>>,
        input_schemas: &[&'a Schema],
    ) -> Self {
        let mut next = || children.next().expect("logical input facts");
        let child_schema = |idx: usize, fallback: &'a LogicalPlan| -> Cow<'a, Schema> {
            match input_schemas.get(idx).copied() {
                Some(s) => Cow::Borrowed(s),
                None => fallback.schema_ref(),
            }
        };
        let exact = |rows| Self {
            min_rows: rows,
            max_rows: Some(rows),
            ..Self::default()
        };
        match plan {
            LogicalPlan::Values { rows, schema } => {
                let mut p = exact(rows.len());
                if rows.is_empty() {
                    for (i, f) in schema.fields.iter().enumerate() {
                        p.record_domain(i, ProvenDomain::empty(f.data_type.clone()));
                    }
                } else if rows.iter().all(|r| r.len() == schema.fields.len()) {
                    for (i, f) in schema.fields.iter().enumerate() {
                        if let Some(d) =
                            bounds::scalar_domain(&f.data_type, rows.iter().map(|r| &r[i]))
                        {
                            p.record_domain(i, d);
                        }
                    }
                }
                p
            }
            // Scan limits, advisory filters, and inferred schema nullability are not
            // guaranteed enforced constraints; enforcing Filter nodes prove predicates.
            LogicalPlan::TableScan(_) | LogicalPlan::CteRef { .. } => Self::default(),
            LogicalPlan::WithCtes { .. } => {
                children.last().map(Cow::into_owned).unwrap_or_default()
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema: output,
            } => {
                let child = next();
                let schema = child_schema(0, input);
                let mut p = child.project(exprs, &schema, output);
                let mut output_slot = projected_slots(exprs, &schema, output);
                p.set_candidate_keys(child.unique_keys.remap(&mut output_slot).0);
                p.ordering = OrderKey::remap(&child.ordering, output_slot);
                p
            }
            LogicalPlan::Filter { input, predicate } => {
                let mut p = next().into_owned();
                p.min_rows = 0;
                p.apply_filter_predicate(predicate, &child_schema(0, input));
                p
            }
            LogicalPlan::Sort { input, exprs } => {
                let mut p = next().into_owned();
                let schema = child_schema(0, input);
                p.ordering = OrderKey::prefix(exprs, &schema);
                p
            }
            LogicalPlan::Limit { skip, fetch, .. } => {
                let mut p = next().into_owned();
                p.limit(*skip, *fetch);
                p
            }
            LogicalPlan::Aggregate {
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                input,
                schema,
            } if default_groups.is_empty() && grouping_sets.is_empty() => {
                let child = next();
                let input = child_schema(0, input);
                let mut p = if group_exprs.is_empty() {
                    exact(1)
                } else {
                    let mut p = child.project(group_exprs, &input, schema);
                    p.min_rows = p.min_rows.min(1);
                    p.set_candidate_keys(vec![(0..group_exprs.len()).collect()]);
                    if !aggr_exprs.is_empty() {
                        let key_det = p
                            .unique_keys
                            .iter()
                            .next()
                            .map(<[usize]>::to_vec)
                            .unwrap_or_else(|| (0..group_exprs.len()).collect());
                        p.functional_deps
                            .insert(key_det, (group_exprs.len()..schema.len()).collect());
                    }
                    p
                };
                for (i, e) in aggr_exprs.iter().enumerate() {
                    let slot = group_exprs.len() + i;
                    let Some(field) = schema.fields.get(slot) else {
                        continue;
                    };
                    let dt = &field.data_type;
                    let Expr::Aggregate {
                        func, args, filter, ..
                    } = e
                    else {
                        continue;
                    };
                    match (func, args.as_slice()) {
                        (AggFunc::Count, _) if *dt == DataType::Int64 => {
                            p.record_domain(slot, bounds::count_domain(0, child.max_rows));
                        }
                        (AggFunc::Min | AggFunc::Max | AggFunc::AnyValue, [arg]) => {
                            let (nn, d) = bounds::derive_expr_domain(arg, &input, &child, &|e| {
                                column_slot(e, &input)
                            });
                            let nullable = (group_exprs.is_empty() && child.min_rows == 0)
                                || !nn
                                || filter.is_some();
                            if !nullable {
                                p.non_null.insert(slot);
                            }
                            if (!group_exprs.is_empty() || child.min_rows > 0)
                                && filter.is_none()
                                && let Some(v) = expression_constant(arg, &input, &child.constants)
                                && *dt == v.data_type()
                            {
                                p.constants.insert(slot, v.clone());
                                p.non_null.insert(slot);
                            }
                            if let Some(d) = d.filter(|d| d.data_type() == dt) {
                                p.record_domain(
                                    slot,
                                    if nullable {
                                        bounds::nullable_domain(&d)
                                    } else {
                                        d
                                    },
                                );
                            }
                        }
                        _ => {}
                    }
                }
                p
            }
            LogicalPlan::Aggregate {
                group_exprs,
                grouping_sets,
                default_groups,
                input,
                schema,
                ..
            } if default_groups.is_empty() => {
                let keys = next().project(group_exprs, &child_schema(0, input), schema);
                Self::grouping_set_facts(&keys, |i| {
                    i < group_exprs.len() && grouping_sets.iter().all(|s| s.keys.contains(&i))
                })
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } => match kind {
                JoinKind::Regular(join_type) => {
                    let ls = child_schema(0, left);
                    let rs = child_schema(1, right);
                    let (on, residual) =
                        crate::plan::split_join_condition(condition.as_ref(), &ls, &rs);
                    let inner = matches!(join_type, JoinType::Inner | JoinType::Cross);
                    let mut p = multiplicity::join(
                        *join_type,
                        &on,
                        residual.as_ref(),
                        (&ls, &rs),
                        schema,
                        next(),
                        next(),
                    );
                    if inner {
                        // Direct typed keys already form equivalences.
                        let keys = on.iter().filter(|(a, b)| {
                            equal_slots(a, b, &ls, &rs).is_none_or(|(a, _)| {
                                !is_substitutable_eq_type(&ls.field(a).data_type)
                            })
                        });
                        let terms: Vec<_> = keys.map(|(a, b)| a.clone().eq(b.clone())).collect();
                        if !terms.is_empty() {
                            p.record_enforced(
                                terms.iter().map(|term| (term, None)),
                                &SchemaSlotIndex::new(&ls.merge(&rs)),
                            );
                        }
                    }
                    p
                }
                JoinKind::MarkIn(_) => {
                    let ls = child_schema(0, left);
                    let rs = child_schema(1, right);
                    let (on, residual) =
                        crate::plan::split_join_condition(condition.as_ref(), &ls, &rs);
                    multiplicity::join(
                        JoinType::LeftMarkIn,
                        &on,
                        residual.as_ref(),
                        (&ls, &rs),
                        schema,
                        next(),
                        next(),
                    )
                }
                JoinKind::Asof(asof) => {
                    let mut p = next().into_owned();
                    p.ordering.clear();
                    if asof.join_type == AsofJoinType::Inner {
                        p.min_rows = 0;
                    }
                    p
                }
            },
            LogicalPlan::Union { schema, .. } => {
                let inputs: Vec<_> = children.collect();
                let (domains, predicates) = Self::union_enforced(&inputs, schema);
                let mut p = multiplicity::union(&inputs, schema);
                for (i, d) in domains {
                    if !p.slot_within(i, &d) {
                        p.tighten_enforced(i, &d);
                    }
                }
                p.absorb_enforced(predicates, schema);
                p
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                ..
            } => {
                let mut p = next().into_owned();
                p.ordering.clear();
                let start = child_schema(0, input).len();
                let prefix = WindowExpr::prefix_function(window_exprs);
                for (i, w) in window_exprs.iter().enumerate() {
                    if w.func.is_rank() {
                        // A prefix that retains peers may include more rows than the limit.
                        let mut upper = p.max_rows;
                        if prefix == Some(w.func)
                            && let Some(n) = *partition_limit
                        {
                            upper = Some(upper.unwrap_or(n).min(n));
                        }
                        p.record_domain(start + i, bounds::count_domain(1, upper));
                    } else if w.func == WindowFunc::Count {
                        p.record_domain(start + i, bounds::count_domain(0, p.max_rows));
                    }
                }
                if partition_limit == &Some(0) {
                    p.limit(0, Some(0));
                } else if partition_limit.is_some() {
                    p.min_rows = p.min_rows.min(1);
                }
                p
            }
            LogicalPlan::Unnest { .. } => {
                let child = next();
                let empty = child.is_contradictory();
                let mut p = Self {
                    functional_deps: match child {
                        Cow::Owned(p) => p.functional_deps,
                        Cow::Borrowed(p) => p.functional_deps.clone(),
                    },
                    ..Self::default()
                };
                if empty {
                    p.max_rows = Some(0);
                }
                p
            }
            _ => Self::default(),
        }
    }
}

/// SQL expression errors are observable when a rewrite changes an evaluation domain.
#[cfg(feature = "test-utils")]
pub fn evaluation_is_infallible(plan: &LogicalPlan, ctes: &HashMap<u64, LogicalPlan>) -> bool {
    LogicalProperties::with_ctes(plan, ctes).infallible
}

fn output_schema<S: Clone + From<Schema>>(
    plan: &LogicalPlan,
    last: Option<&S>,
    input: Option<&Schema>,
) -> S {
    match plan {
        LogicalPlan::Filter { .. }
        | LogicalPlan::Sort { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::WithCtes { .. } => last.cloned().unwrap_or_else(|| plan.schema().into()),
        LogicalPlan::Unnest { fields, .. } if let Some(input) = input => {
            let mut schema = input.clone();
            schema.fields.extend(fields.iter().cloned());
            schema.into()
        }
        _ => plan.schema().into(),
    }
}

fn node_is_infallible(plan: &LogicalPlan, input_schemas: &[&Schema]) -> bool {
    match plan {
        LogicalPlan::TableScan(s) => s.filters.iter().all(Expr::is_infallible),
        LogicalPlan::Values { .. }
        | LogicalPlan::Limit { .. }
        | LogicalPlan::WithCtes { .. }
        | LogicalPlan::Union { .. } => true,
        LogicalPlan::Filter { predicate, .. } => predicate.is_infallible(),
        LogicalPlan::Project { exprs, .. } => exprs.iter().all(Expr::is_infallible),
        LogicalPlan::Sort { exprs, .. } => exprs.iter().all(|s| s.expr.is_infallible()),
        LogicalPlan::Join {
            left,
            right,
            condition,
            kind: JoinKind::Regular(JoinType::Inner | JoinType::Cross),
            ..
        } => {
            if condition.is_none() {
                return true;
            }
            let ls = match input_schemas.first().copied() {
                Some(s) => Cow::Borrowed(s),
                None => left.schema_ref(),
            };
            let rs = match input_schemas.get(1).copied() {
                Some(s) => Cow::Borrowed(s),
                None => right.schema_ref(),
            };
            let (on, filter) = crate::plan::split_join_condition(condition.as_ref(), &ls, &rs);
            on.iter().all(|(a, b)| {
                a.is_infallible()
                    && b.is_infallible()
                    && a.data_type(&ls)
                        .is_ok_and(|ty| b.data_type(&rs).ok().as_ref() == Some(&ty))
            }) && filter.as_ref().is_none_or(Expr::is_infallible)
        }
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            grouping_sets,
            aggr_exprs,
            default_groups,
            schema,
        } => {
            let agg_infallible = |e: &Expr| match e {
                Expr::Aggregate {
                    func:
                        AggFunc::Count
                        | AggFunc::Min
                        | AggFunc::Max
                        | AggFunc::AnyValue
                        | AggFunc::BoolAnd
                        | AggFunc::BoolOr,
                    args,
                    filter,
                    order_by,
                    ..
                } => {
                    order_by.is_empty()
                        && args.iter().all(Expr::is_infallible)
                        && filter.as_deref().is_none_or(Expr::is_infallible)
                }
                _ => false,
            };
            if !default_groups.is_empty()
                || !aggr_exprs.iter().all(agg_infallible)
                || !group_exprs.iter().all(Expr::is_infallible)
            {
                return false;
            }
            let source = match input_schemas.first().copied() {
                Some(s) => Cow::Borrowed(s),
                None => input.schema_ref(),
            };
            crate::plan::validate_default_groups_with_sets(
                default_groups,
                group_exprs,
                grouping_sets,
                &source,
                schema,
            )
            .is_ok()
        }
        _ => false,
    }
}
