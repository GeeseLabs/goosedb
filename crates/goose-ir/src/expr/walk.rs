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

use std::collections::HashSet;

use goose_types::ColumnId;

use crate::LogicalPlan;
use crate::UntypedExpr;
use crate::expr::Expr;
use crate::expr::ScalarFunc;

/// Store plans, typed expressions, and untyped expressions at their own sizes while draining
/// nested trees iteratively without stack recursion.
#[derive(Default)]
pub(crate) struct DropWorklist {
    exprs: Vec<Expr>,
    untyped: Vec<UntypedExpr>,
    plans: Vec<(usize, crate::LogicalPlan)>,
}

impl DropWorklist {
    pub(crate) fn push_expr(&mut self, expr: Expr) {
        if !expr.is_leaf() {
            self.exprs.push(expr);
        }
    }

    pub(crate) fn push_untyped(&mut self, expr: UntypedExpr) {
        if !expr.is_leaf() {
            self.untyped.push(expr);
        }
    }

    pub(crate) fn push_plan(&mut self, plan: crate::LogicalPlan) {
        // A plan follows every expression pushed after it in the worklist.
        if !plan.is_leaf_for_drop() {
            self.plans.push((self.exprs.len(), plan));
        }
    }

    pub(crate) fn drain(mut self) {
        loop {
            if let Some(mut node) = self.untyped.pop() {
                push_untyped_drop_children(&mut node, &mut self);
            } else if self
                .plans
                .last()
                .is_some_and(|(depth, _)| *depth == self.exprs.len())
            {
                let (_, mut node) = self.plans.pop().expect("plan in drop worklist");
                crate::plan::push_plan_drop_children(&mut node, &mut self);
            } else if let Some(mut node) = self.exprs.pop() {
                push_expr_drop_children(&mut node, &mut self);
            } else {
                break;
            }
        }
    }
}

pub(crate) fn push_untyped_drop_children(node: &mut UntypedExpr, stack: &mut DropWorklist) {
    match node {
        UntypedExpr::Typed(inner) => {
            stack.push_expr(inner.take());
            return;
        }
        UntypedExpr::ScalarSubquery(plan)
        | UntypedExpr::Exists { subquery: plan, .. }
        | UntypedExpr::InSubquery { subquery: plan, .. } => {
            stack.push_plan(plan.take());
        }
        _ => {}
    }
    let Ok(()) = node.try_for_each_child_mut(|child| {
        stack.push_untyped(child.take());
        Ok::<_, std::convert::Infallible>(())
    });
}

fn push_expr_drop_children(node: &mut Expr, stack: &mut DropWorklist) {
    // Ordinary child traversal respects lexical scopes. Destruction owns the
    // nested query itself as well, so transfer it to the same iterative worklist.
    if let Some(plan) = node.subquery_plan_mut() {
        stack.push_plan(plan.take());
    }
    let Ok(()) = node.try_for_each_child_mut(|child| {
        stack.push_expr(child.take());
        Ok::<_, std::convert::Infallible>(())
    });
}

impl Drop for Expr {
    fn drop(&mut self) {
        if self.is_leaf() {
            return;
        }
        let mut stack = DropWorklist::default();
        push_expr_drop_children(self, &mut stack);
        stack.drain();
    }
}

enum ScopeRef<'a> {
    Column(ColumnId, Option<&'a str>, &'a str),
    Subquery(&'a crate::LogicalPlan),
}

macro_rules! expr_children {
    ($name:ident, $iter:ident, $deref:ident $(,$mutable:ident)? $(; $located:ident, $json_cast:ident, $typed:ident)?) => {
        pub(crate) fn $name<'a, E>(
            &'a $($mutable)? self,
            mut visit: impl FnMut(&'a $($mutable)? Self) -> Result<(), E>,
        ) -> Result<(), E> {
            match self {
                Self::ScalarFunction { args, .. } => args.$iter().try_for_each(visit),
                Self::Aggregate { args, filter, order_by, .. } => args.$iter()
                    .chain(order_by.$iter().map(|s| &$($mutable)? s.expr))
                    .chain(filter.$deref()).try_for_each(visit),
                Self::BinaryExpr { left, right, .. } => {
                    visit(left)?;
                    visit(right)
                }
                $(Self::$located { expr, .. } | Self::$json_cast { expr, .. } |)? Self::UnaryExpr { expr, .. } | Self::Cast { expr, .. }
                | Self::TryCast { expr, .. } | Self::Try(expr)
                | Self::InSubquery { expr, .. } | Self::IsNull(expr) | Self::IsNotNull(expr) => visit(expr),
                Self::Case { operand, when_then, else_expr, .. } => {
                    if let Some(e) = operand { visit(e)?; }
                    for (w, t) in when_then { visit(w)?; visit(t)?; }
                    if let Some(e) = else_expr { visit(e)?; }
                    Ok(())
                }
                Self::Between { expr, low, high, .. } => {
                    visit(expr)?;
                    visit(low)?;
                    visit(high)
                }
                Self::InList { expr, list, .. } => {
                    visit(expr)?;
                    list.$iter().try_for_each(visit)
                }
                Self::Column { .. } | Self::OuterColumn { .. } | Self::ScalarSubquery(_)
                | Self::Exists { .. } | Self::Literal(_) $(| Self::$typed(_))? => Ok(()),
            }
        }
    };
}
pub(crate) use expr_children;

macro_rules! impl_expr_walk {
    ($ty:ident $(; $located:ident, $json_cast:ident, $typed:ident)?) => {
        impl $ty {
            $crate::expr::expr_children!(try_for_each_child_mut, iter_mut, as_deref_mut, mut $(; $located, $json_cast, $typed)?);
            pub(crate) fn is_leaf(&self) -> bool {
                matches!(
                    self,
                    Self::Literal(_)
                        | Self::Column { .. }
                        | Self::OuterColumn { .. }
                )
            }
            $crate::expr::expr_children!(try_for_each_child, iter, as_deref $(; $located, $json_cast, $typed)?);
            /// Walk this expression within its lexical scope. Subquery plans are separate scopes.
            #[stacksafe::stacksafe]
            pub fn any_expr<'a>(&'a self, test: &mut impl FnMut(&'a Self) -> bool) -> bool {
                test(self) || self.any_child(|e| e.any_expr(test))
            }

            /// Test immediate expression children, excluding nested query scopes.
            pub fn any_child<'a>(&'a self, mut visit: impl FnMut(&'a Self) -> bool) -> bool {
                self.try_for_each_child(|child| if visit(child) { Err(()) } else { Ok(()) })
                    .is_err()
            }
        }
    };
}
pub(crate) use impl_expr_walk;

impl_expr_walk!(Expr);

impl LogicalPlan {
    /// Visit expressions in operator order, including CTE definitions and expression subqueries.
    /// The first visitor error stops the entire walk.
    pub fn try_visit_exprs_with_subqueries<'a, E>(
        &'a self,
        visit: &mut impl FnMut(&'a Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        self.try_visit(&mut |plan| {
            plan.try_for_each_expression(|expr| expr.try_visit_exprs_with_subqueries(visit))
        })
    }

    /// Like [`Self::any_expr`], crossing subquery boundaries until the first match.
    pub fn any_expr_with_subqueries<'a>(&'a self, test: &mut impl FnMut(&'a Expr) -> bool) -> bool {
        self.try_visit_exprs_with_subqueries(&mut |e| if test(e) { Err(()) } else { Ok(()) })
            .is_err()
    }
}

impl Expr {
    /// Returns the nested [`LogicalPlan`] if `self` is a `ScalarSubquery`, `Exists`, or
    /// `InSubquery`.
    pub fn subquery_plan(&self) -> Option<&LogicalPlan> {
        match self {
            Self::InSubquery { subquery, .. }
            | Self::Exists { subquery, .. }
            | Self::ScalarSubquery(subquery) => Some(subquery),
            _ => None,
        }
    }

    /// Mutable counterpart of [`Self::subquery_plan`].
    pub fn subquery_plan_mut(&mut self) -> Option<&mut LogicalPlan> {
        match self {
            Self::InSubquery { subquery, .. }
            | Self::Exists { subquery, .. }
            | Self::ScalarSubquery(subquery) => Some(subquery),
            _ => None,
        }
    }

    /// Visit this node, its expression children, then its subquery plan, stopping on error.
    /// In particular the left operand of IN precedes the subquery.
    #[stacksafe::stacksafe]
    pub fn try_visit_exprs_with_subqueries<'a, E>(
        &'a self,
        visit: &mut impl FnMut(&'a Expr) -> Result<(), E>,
    ) -> Result<(), E> {
        visit(self)?;
        self.try_for_each_child(|child| child.try_visit_exprs_with_subqueries(visit))?;
        if let Some(plan) = self.subquery_plan() {
            plan.try_visit_exprs_with_subqueries(visit)?;
        }
        Ok(())
    }

    /// Like [`Self::any_expr`], crossing subquery boundaries until the first match.
    pub fn any_expr_with_subqueries<'a>(&'a self, test: &mut impl FnMut(&'a Expr) -> bool) -> bool {
        self.try_visit_exprs_with_subqueries(&mut |e| if test(e) { Err(()) } else { Ok(()) })
            .is_err()
    }

    fn walk_scope_refs<'a>(&'a self, visit: &mut impl FnMut(ScopeRef<'a>)) {
        self.any_expr(&mut |expr| {
            if let Self::Column {
                id,
                qualifier,
                name,
                ..
            } = expr
            {
                visit(ScopeRef::Column(*id, qualifier.as_deref(), name));
            } else if let Some(subquery) = expr.subquery_plan() {
                visit(ScopeRef::Subquery(subquery));
            }
            false
        });
    }

    /// Collects authoritative bound [`ColumnId`]s referenced by this expression.
    pub fn referenced_column_ids(&self, out: &mut HashSet<ColumnId>) {
        self.walk_scope_refs(&mut |node| match node {
            ScopeRef::Column(id, _qualifier, _name) => {
                if id.is_bound() {
                    out.insert(id);
                }
            }
            ScopeRef::Subquery(subquery) => subquery.outer_reference_ids(1, out),
        });
    }

    pub fn referenced_columns(&self, out: &mut HashSet<String>) {
        self.walk_scope_refs(&mut |node| match node {
            ScopeRef::Column(_id, _qualifier, name) => {
                out.insert(name.to_owned());
            }
            ScopeRef::Subquery(subquery) => subquery.outer_references(1, out),
        });
    }

    pub fn contains_subquery(&self) -> bool {
        self.any_expr(&mut |expr| expr.subquery_plan().is_some())
    }

    pub fn contains_aggregate(&self) -> bool {
        self.any_expr(&mut |e| matches!(e, Self::Aggregate { .. }))
    }

    pub fn contains_unnest(&self) -> bool {
        self.any_expr(&mut |expr| {
            matches!(
                expr,
                Self::ScalarFunction {
                    func: ScalarFunc::Unnest,
                    ..
                }
            )
        })
    }
}
