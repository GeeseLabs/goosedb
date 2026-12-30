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
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_common::error::IrError;
use goose_types::ColumnId;
use goose_types::Schema;

use crate::expr::Expr;
use crate::plan::CteDef;
use crate::plan::JoinKind;
use crate::plan::LogicalPlan;
use crate::plan::validate_unnest;

// Borrowed inspection, owned rewrites and iterative destruction must agree on
// the order of children and expression roots, including CTE definitions and ASOF times.
macro_rules! logical_inputs {
    ($children:ident, $expressions:ident, $iter:ident, $window:ident $(, $mutable:ident)?) => {
        pub fn $children<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Self) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::WithCtes { ctes, body } => {
                    for cte in ctes { visit(&$($mutable)? cte.plan)?; }
                    visit(body)
                }
                Self::Join { left, right, .. } => {
                    visit(left)?;
                    visit(right)
                }
                Self::Union { inputs, .. } => inputs.$iter().try_for_each(visit),
                Self::Filter { input, .. }
                | Self::Unnest { input, .. } | Self::Window { input, .. }
                | Self::Project { input, .. } | Self::Aggregate { input, .. }
                | Self::Sort { input, .. } | Self::Limit { input, .. } => visit(input),
                Self::TableScan(_) | Self::CteRef { .. } | Self::Values { .. } => Ok(()),
            }
        }

        pub(crate) fn $expressions<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Expr) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::Unnest { exprs, outer_on, .. } => exprs.$iter().chain(outer_on).try_for_each(visit),
                Self::Window { window_exprs, .. } => window_exprs.$iter().flat_map(|w| w.$window()).try_for_each(visit),
                Self::TableScan(spec) => spec.filters.$iter().try_for_each(visit),
                Self::Filter { predicate, .. } => visit(predicate),
                Self::Project { exprs, .. } => exprs.$iter().try_for_each(visit),
                Self::Aggregate { group_exprs, aggr_exprs, .. } => group_exprs.$iter().chain(aggr_exprs).try_for_each(visit),
                Self::Join { kind, condition, .. } => {
                    match kind {
                        JoinKind::Regular(_) => {}
                        JoinKind::Asof(asof) => {
                            visit(&$($mutable)? asof.left_time)?;
                            visit(&$($mutable)? asof.right_time)?;
                        }
                        JoinKind::MarkIn(mark_in) => {
                            visit(&$($mutable)? mark_in.left_expr)?;
                            visit(&$($mutable)? mark_in.right_expr)?;
                        }
                    }
                    condition.$iter().try_for_each(visit)
                }
                Self::Sort { exprs, .. } =>
                    exprs.$iter().try_for_each(|key| visit(&$($mutable)? key.expr)),
                Self::WithCtes { .. } | Self::CteRef { .. } | Self::Limit { .. }
                | Self::Union { .. } | Self::Values { .. } => Ok(()),
            }
        }
    };
}

impl LogicalPlan {
    /// Base tables referenced by this plan, including scans in expression subqueries.
    pub fn referenced_tables(&self) -> Vec<String> {
        #[stacksafe::stacksafe]
        fn collect(plan: &LogicalPlan, names: &mut BTreeSet<String>) {
            if let LogicalPlan::TableScan(spec) = plan {
                names.insert(spec.table_name.clone());
            }
            plan.visit_direct_subqueries(&mut |subquery| collect(subquery, names));
            for child in plan.children() {
                collect(child, names);
            }
        }
        let mut names = BTreeSet::new();
        collect(self, &mut names);
        names.into_iter().collect()
    }

    /// Walk relational inputs in definition order. A CTE reference is a leaf,
    /// so a shared definition is visited once and independent scopes stay distinct.
    #[stacksafe::stacksafe]
    pub fn try_visit<'a, E>(
        &'a self,
        visit: &mut impl FnMut(&'a Self) -> Result<(), E>,
    ) -> Result<(), E> {
        visit(self)?;
        self.try_for_each_child(|input| input.try_visit(visit))
    }

    /// Visit expressions in this relational tree without entering nested expression subqueries.
    #[stacksafe::stacksafe]
    pub fn any_expr(&self, test: &mut impl FnMut(&Expr) -> bool) -> bool {
        self.any_direct_expr(test)
            || self
                .try_for_each_child(|p| if p.any_expr(test) { Err(()) } else { Ok(()) })
                .is_err()
    }

    /// Tests expression nodes attached to this operator without visiting child plans.
    pub fn any_direct_expr(&self, test: &mut impl FnMut(&Expr) -> bool) -> bool {
        self.try_for_each_expression(|expr| if expr.any_expr(test) { Err(()) } else { Ok(()) })
            .is_err()
    }

    /// Visits every nested subquery plan directly attached to this operator's expressions
    /// without recursing into relational child plans.
    pub fn visit_direct_subqueries(&self, visit: &mut impl FnMut(&Self)) {
        self.any_direct_expr(&mut |expr| {
            if let Some(sub) = expr.subquery_plan() {
                visit(sub);
            }
            false
        });
    }

    /// Walks the reachable relational tree including nested expression subqueries and
    /// referenced CTE definitions (in reverse dependency order so unused CTEs are skipped).
    #[stacksafe::stacksafe]
    pub fn visit_reachable(&self, uses: &mut HashMap<u64, usize>, visit: &mut impl FnMut(&Self)) {
        visit(self);
        match self {
            Self::CteRef { id, .. } => {
                *uses.entry(*id).or_default() += 1;
            }
            Self::WithCtes { ctes, body } => {
                body.visit_reachable(uses, visit);
                for cte in ctes.iter().rev() {
                    if uses.get(&cte.id).copied().unwrap_or(0) > 0 {
                        cte.plan.visit_reachable(uses, visit);
                    }
                }
            }
            _ => {
                self.visit_direct_subqueries(&mut |sub| sub.visit_reachable(uses, visit));
                for child in self.children() {
                    child.visit_reachable(uses, visit);
                }
            }
        }
    }

    /// Collects the names of all table scans reachable from this plan (skipping unused CTEs).
    pub fn reachable_table_names(&self) -> BTreeSet<String> {
        let mut tables = BTreeSet::new();
        self.visit_reachable(&mut HashMap::new(), &mut |node| {
            if let Self::TableScan(scan) = node {
                tables.insert(scan.table_name.clone());
            }
        });
        tables
    }

    /// Collect references to a given enclosing query, respecting nested lexical scopes.
    #[stacksafe::stacksafe]
    pub fn outer_references(&self, depth: usize, out: &mut HashSet<String>) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn { name, depth: d, .. } if *d == depth => {
                    out.insert(name.clone());
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => p.outer_references(depth + 1, out),
                _ => {}
            }
            false
        });
    }

    /// Collect authoritative bound [`ColumnId`] references to a given enclosing query,
    /// resolving unbound outer references against `schema`.
    #[stacksafe::stacksafe]
    pub fn outer_reference_ids_in(
        &self,
        depth: usize,
        schema: &Schema,
        out: &mut HashSet<ColumnId>,
    ) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn {
                    id,
                    qualifier,
                    name,
                    depth: d,
                    ..
                } if *d == depth => {
                    let resolved = schema
                        .resolve_column(*id, qualifier.as_deref(), name)
                        .map_or(*id, |idx| schema.field(idx).column_id());
                    if resolved.is_bound() {
                        out.insert(resolved);
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => {
                    p.outer_reference_ids_in(depth + 1, schema, out)
                }
                _ => {}
            }
            false
        });
    }

    /// Collect authoritative bound [`ColumnId`] references to a given enclosing query,
    /// respecting nested lexical scopes.
    #[stacksafe::stacksafe]
    pub(crate) fn outer_reference_ids(&self, depth: usize, out: &mut HashSet<ColumnId>) {
        self.any_expr(&mut |e| {
            match e {
                Expr::OuterColumn { id, depth: d, .. } if *d == depth => {
                    if id.is_bound() {
                        out.insert(*id);
                    }
                }
                Expr::ScalarSubquery(p)
                | Expr::Exists { subquery: p, .. }
                | Expr::InSubquery { subquery: p, .. } => p.outer_reference_ids(depth + 1, out),
                _ => {}
            }
            false
        });
    }

    #[stacksafe::stacksafe]
    pub fn schema_ref(&self) -> Cow<'_, Schema> {
        match self {
            LogicalPlan::WithCtes { body, .. } => body.schema_ref(),
            LogicalPlan::CteRef { schema, .. } => Cow::Borrowed(schema),
            LogicalPlan::TableScan(spec) => {
                if spec.projection.is_none()
                    && spec.schema.fields.iter().all(|f| f.qualifier.is_some())
                {
                    Cow::Borrowed(&spec.schema)
                } else {
                    Cow::Owned(spec.projected_schema())
                }
            }
            LogicalPlan::Filter { input, .. }
            | LogicalPlan::Sort { input, .. }
            | LogicalPlan::Limit { input, .. } => input.schema_ref(),
            LogicalPlan::Unnest { input, fields, .. } => {
                let mut schema = input.schema();
                schema.fields.extend(fields.iter().cloned());
                Cow::Owned(schema)
            }
            LogicalPlan::Window { schema, .. }
            | LogicalPlan::Project { schema, .. }
            | LogicalPlan::Aggregate { schema, .. }
            | LogicalPlan::Join { schema, .. }
            | LogicalPlan::Union { schema, .. }
            | LogicalPlan::Values { schema, .. } => Cow::Borrowed(schema),
        }
    }

    pub fn schema(&self) -> Schema {
        self.schema_ref().into_owned()
    }

    logical_inputs!(
        try_for_each_child,
        try_for_each_expression,
        iter,
        expressions
    );
    logical_inputs!(
        try_for_each_child_mut,
        try_for_each_expression_mut,
        iter_mut,
        expressions_mut,
        mut
    );

    pub fn children(&self) -> Vec<&LogicalPlan> {
        let mut children = Vec::new();
        let Ok(()) = self.try_for_each_child(|input| {
            children.push(input);
            Ok::<_, std::convert::Infallible>(())
        });
        children
    }

    /// Rebuild just this node; replacement children may contain large subtrees.
    pub fn with_new_children(
        &self,
        mut children: Vec<LogicalPlan>,
    ) -> Result<LogicalPlan, IrError> {
        fn one(
            mut children: Vec<LogicalPlan>,
            message: &'static str,
        ) -> Result<Box<LogicalPlan>, IrError> {
            if children.len() != 1 {
                return Err(IrError::invalid_plan(message));
            }
            Ok(Box::new(children.pop().unwrap()))
        }
        // Clone operator metadata only. Cloning the input and then overwriting its
        // children would make canonicalization quadratic in the depth of a join tree.
        macro_rules! unary {
            ($kind:ident, $message:literal $(, $field:ident)*) => {
                Self::$kind { input: one(children, $message)?, $($field: $field.to_owned(),)* }
            }
        }
        macro_rules! binary {
            ($kind:ident $(, $field:ident)*) => {{
                let [left, right] = <[_; 2]>::try_from(children)
                    .map_err(|_| IrError::invalid_plan(concat!(stringify!($kind), " takes 2 children")))?;
                Self::$kind { left: Box::new(left), right: Box::new(right), $($field: $field.to_owned(),)* }
            }}
        }
        Ok(match self {
            Self::TableScan(_) | Self::CteRef { .. } | Self::Values { .. } => {
                if !children.is_empty() {
                    return Err(IrError::invalid_plan("Leaf node takes 0 children"));
                }
                self.clone()
            }
            Self::Filter { predicate, .. } => unary!(Filter, "Filter takes 1 child", predicate),
            Self::Project { exprs, schema, .. } => {
                unary!(Project, "Project takes 1 child", exprs, schema)
            }
            Self::Aggregate {
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema,
                ..
            } => unary!(
                Aggregate,
                "Aggregate takes 1 child",
                group_exprs,
                grouping_sets,
                aggr_exprs,
                default_groups,
                schema
            ),
            Self::Join {
                kind,
                condition,
                schema,
                ..
            } => binary!(Join, kind, condition, schema),
            Self::Sort { exprs, .. } => unary!(Sort, "Sort takes 1 child", exprs),
            Self::Limit { skip, fetch, .. } => unary!(Limit, "Limit takes 1 child", skip, fetch),
            Self::Union { schema, .. } => Self::Union {
                inputs: children,
                schema: schema.clone(),
            },
            Self::Window {
                window_exprs,
                partition_limit,
                schema,
                ..
            } => unary!(
                Window,
                "Window takes one child",
                window_exprs,
                partition_limit,
                schema
            ),
            Self::Unnest {
                mode,
                exprs,
                fields,
                outer_on,
                ..
            } => {
                let input = one(children, "Unnest requires one input")?;
                validate_unnest(&input.schema(), exprs, fields, outer_on.as_ref(), *mode)?;
                Self::Unnest {
                    mode: *mode,
                    input,
                    exprs: exprs.clone(),
                    fields: fields.clone(),
                    outer_on: outer_on.clone(),
                }
            }
            Self::WithCtes { ctes, .. } => {
                if children.len() != ctes.len() + 1 {
                    return Err(IrError::invalid_plan(
                        "WithCtes requires one child per CTE plus body",
                    ));
                }
                let body = Box::new(children.pop().unwrap());
                Self::WithCtes {
                    body,
                    ctes: ctes
                        .iter()
                        .zip(children)
                        .map(|(def, plan)| CteDef {
                            materialized: def.materialized,
                            id: def.id,
                            plan,
                        })
                        .collect(),
                }
            }
        })
    }
}
