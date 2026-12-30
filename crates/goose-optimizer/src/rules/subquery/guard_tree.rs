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

//! Non-cross 3VL permission-tree guard synthesis for fallible uncorrelated subqueries.

pub(crate) mod lazy_scalar;
pub(crate) mod overflow;
pub(crate) mod permission;

use std::collections::HashMap;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::transform_expr_up;

use crate::algebra::Scope;
use crate::algebra::expr_is_infallible_folded;
use crate::algebra::expr_with_subqueries_infallible;
use crate::algebra::plan_is_infallible_subquery_mut;
use crate::rules::subquery::Rewrite;
use crate::rules::subquery::guard_tree::lazy_scalar::PreparedCheckedTop;
use crate::rules::subquery::guard_tree::lazy_scalar::PreparedLazyEval;
use crate::rules::subquery::guard_tree::lazy_scalar::classify_lazy_scalar;
use crate::rules::subquery::guard_tree::lazy_scalar::collect_nested_lazy_scalars;
#[cfg(feature = "test-utils")]
pub use crate::rules::subquery::guard_tree::overflow::checked_expr_error_predicate;
use crate::rules::subquery::guard_tree::permission::flatten_cross_leaves;
use crate::rules::subquery::guard_tree::permission::join_forest_is_acyclic;
use crate::rules::subquery::guard_tree::permission::left_anti;
use crate::rules::subquery::guard_tree::permission::left_semi;
pub(crate) use crate::rules::subquery::guard_tree::permission::not_false_expr;
use crate::rules::subquery::guard_tree::permission::one_column_error;
use crate::rules::subquery::guard_tree::permission::referenced_leaves;
use crate::rules::subquery::has_parent_reference;
use crate::rules::subquery::is_subquery;
use crate::rules::subquery::restore;
use crate::support::bindings::wrap_filter;

/// How `try_lift_with_non_cross_guard` can lift a filter's first fallible
/// conjunct.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum UncorrelatedConjunctKind<'a> {
    /// Uncorrelated scalar subqueries in an otherwise infallible expression with
    /// no `AND`/`OR`, `CASE`, `EXISTS` or `IN` around them.
    Scalar,
    /// `probe IN (uncorrelated subquery)` with an infallible, subquery-free probe.
    In {
        probe: &'a Expr,
        subquery: &'a LogicalPlan,
    },
    /// `[NOT] EXISTS (uncorrelated subquery)`.
    Exists {
        subquery: &'a LogicalPlan,
        negated: bool,
    },
}

impl<'a> UncorrelatedConjunctKind<'a> {
    /// `None` when the conjunct needs the general guarded path.
    pub fn classify(expr: &'a Expr, schema: &Schema) -> Option<Self> {
        if let Expr::InSubquery {
            comparison: BinaryOp::Eq,
            expr: probe,
            subquery,
            negated: false,
        } = expr
        {
            let liftable = !probe.any_expr(&mut is_subquery)
                && expr_is_infallible_folded(probe, schema, true)
                && !has_parent_reference(subquery);
            return liftable.then_some(Self::In { probe, subquery });
        }
        if let Expr::Exists { subquery, negated } = expr {
            return (!has_parent_reference(subquery)).then_some(Self::Exists {
                subquery,
                negated: *negated,
            });
        }
        let blocked = expr.any_expr(&mut |node| match node {
            Expr::ScalarSubquery(sub) => has_parent_reference(sub),
            Expr::Exists { .. }
            | Expr::InSubquery { .. }
            | Expr::Case { .. }
            | Expr::OuterColumn { .. } => true,
            Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::Coalesce,
                args,
                ..
            } if args
                .iter()
                .skip(1)
                .any(|arg| arg.any_expr(&mut is_subquery)) =>
            {
                true
            }
            Expr::BinaryExpr { op, .. } => op.is_logical(),
            _ => false,
        });
        if blocked {
            return None;
        }
        // Infallible once each scalar subquery is replaced by a typed column.
        let mut fields = schema.fields.clone();
        let replaced = transform_expr_up(expr.clone(), &mut |node| match &node {
            Expr::ScalarSubquery(sub) => {
                let sub_schema = sub.schema();
                let f0 = sub_schema.fields.first().ok_or_else(one_column_error)?;
                let field = Field::new("__scalar_probe", f0.data_type.clone(), true)
                    .with_id(goose_ir::next_column_id());
                fields.push(field.clone());
                Ok(Transformed::yes(col_ref(&field)))
            }
            _ => Ok(Transformed::no(node)),
        })
        .ok()?;
        let saw_scalar = fields.len() > schema.len();
        let dummy_schema = Schema::new(fields.into_vec());
        (saw_scalar && expr_is_infallible_folded(&replaced.data, &dummy_schema, true))
            .then_some(Self::Scalar)
    }
}

/// Checks whether `expr` is an uncorrelated scalar-subquery conjunct whose outer wrapper
/// expression may itself be fallible (e.g. `CAST(d.dseq AS INT) = (SELECT ...)`).
fn is_uncorrelated_scalar_with_fallible_outer(expr: &Expr) -> bool {
    let mut saw_scalar = false;
    let blocked = expr.any_expr(&mut |node| match node {
        Expr::ScalarSubquery(sub) => {
            saw_scalar = true;
            has_parent_reference(sub) || sub.schema().fields.len() != 1
        }
        Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::Case { .. }
        | Expr::OuterColumn { .. } => true,
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Coalesce,
            args,
            ..
        } if args
            .iter()
            .skip(1)
            .any(|arg| arg.any_expr(&mut is_subquery)) =>
        {
            true
        }
        Expr::BinaryExpr { op, .. } => op.is_logical(),
        _ => false,
    });
    saw_scalar && !blocked
}

fn expr_contains_volatile(expr: &Expr) -> bool {
    expr.any_expr(&mut |node| {
        matches!(
            node,
            Expr::ScalarFunction { func, .. } if !func.is_deterministic()
        )
    })
}

enum ChainRefinement {
    Scalar {
        scalar_ctes: Vec<(LogicalPlan, Field)>,
        rewritten: Expr,
    },
    In {
        rhs_cte: LogicalPlan,
        rhs_field: Field,
        probe: Expr,
    },
    Exists {
        rhs_cte: LogicalPlan,
        negated: bool,
    },
}

struct LiftedNonCrossConjunct {
    base: LogicalPlan,
    refinement: Option<ChainRefinement>,
}

impl Rewrite {
    /// Refines `leaf` with a single-leaf scalar predicate `rewritten` (`NOT FALSE` semantics)
    /// referencing already-guarded 1-row scalar CTEs `scalar_ctes`, preserving `leaf`'s original
    /// schema and `ColumnId`s so subsequent permission trees stay acyclic without `Cross` joins.
    fn refine_guard_leaf(
        &mut self,
        leaf: LogicalPlan,
        scalar_ctes: &[(LogicalPlan, Field)],
        rewritten: &Expr,
    ) -> Result<LogicalPlan, IrError> {
        let orig_schema = leaf.schema();
        let mut plan = leaf;
        let mut remap: HashMap<ColumnId, Field> = HashMap::with_capacity(scalar_ctes.len());
        for (scalar_cte, out_field) in scalar_ctes {
            let cte_orig = scalar_cte.schema().field(0).clone();
            let (fresh_scalar, mut fresh_fields) =
                self.project_fresh_cols(scalar_cte.clone(), std::slice::from_ref(&cte_orig));
            let fresh_field = fresh_fields.remove(0).with_nullable(out_field.nullable);
            remap.insert(out_field.id, fresh_field.clone());
            let mut merged_fields = plan.schema().fields.into_vec();
            merged_fields.push(fresh_field);
            plan = LogicalPlan::Join {
                left: Box::new(plan),
                right: Box::new(fresh_scalar),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: None,
                schema: Schema::new(merged_fields),
            };
        }
        let remapped = transform_expr_up(rewritten.clone(), &mut |node| {
            if let Expr::Column { id, .. } = &node
                && let Some(fresh) = remap.get(id)
            {
                return Ok(Transformed::yes(col_ref(fresh)));
            }
            Ok(Transformed::no(node))
        })?
        .data;
        let plan_schema = plan.schema();
        let filtered = wrap_filter(plan, vec![not_false_expr(remapped, &plan_schema)]);
        Ok(restore(filtered, orig_schema))
    }

    fn apply_chain_refinement(
        &mut self,
        leaf: LogicalPlan,
        refinement: ChainRefinement,
    ) -> Result<LogicalPlan, IrError> {
        match refinement {
            ChainRefinement::Scalar {
                scalar_ctes,
                rewritten,
            } => self.refine_guard_leaf(leaf, &scalar_ctes, &rewritten),
            ChainRefinement::In {
                rhs_cte,
                rhs_field,
                probe,
            } => self.refine_guard_leaf_in(leaf, &rhs_cte, &rhs_field, &probe),
            ChainRefinement::Exists { rhs_cte, negated } => {
                let orig = rhs_cte.schema().field(0).clone();
                let (guard_rhs, _) = self.project_fresh_cols(rhs_cte, std::slice::from_ref(&orig));
                Ok(if negated {
                    left_anti(leaf, guard_rhs, Vec::new())
                } else {
                    left_semi(leaf, guard_rhs, Vec::new())
                })
            }
        }
    }

    fn attach_in_conjunct(
        &mut self,
        base: LogicalPlan,
        mut rhs: LogicalPlan,
        field: Field,
        probe: &Expr,
        share_for_chain: bool,
    ) -> (LogicalPlan, Option<ChainRefinement>) {
        if share_for_chain {
            self.share_outer(&mut rhs);
            let (base_rhs, mut bf) =
                self.project_fresh_cols(rhs.clone(), std::slice::from_ref(&field));
            let base = left_semi(
                base,
                base_rhs,
                vec![(probe.clone(), col_ref(&bf.remove(0)))],
            );
            (
                base,
                Some(ChainRefinement::In {
                    rhs_cte: rhs,
                    rhs_field: field,
                    probe: probe.clone(),
                }),
            )
        } else {
            (
                left_semi(base, rhs, vec![(probe.clone(), col_ref(&field))]),
                None,
            )
        }
    }

    fn attach_exists_conjunct(
        &mut self,
        base: LogicalPlan,
        subquery: &LogicalPlan,
        permission: &LogicalPlan,
        negated: bool,
        share_for_chain: bool,
    ) -> Result<(LogicalPlan, Option<ChainRefinement>), IrError> {
        let planned = self.plan_unshared(subquery.clone())?;
        let needs_guard = Self::plan_needs_evaluation_guard(&planned);
        let guarded = self.guard_evaluation_with_permission(planned, permission.clone())?;
        let mut rhs = self.limit_one_true(guarded);
        if needs_guard {
            rhs = left_semi(rhs, permission.clone(), Vec::new());
        }
        let join_type = if negated {
            JoinType::LeftAnti
        } else {
            JoinType::LeftSemi
        };
        let base_schema = base.schema();
        if share_for_chain {
            self.share_outer(&mut rhs);
            let orig = rhs.schema().field(0).clone();
            let (base_rhs, _) = self.project_fresh_cols(rhs.clone(), std::slice::from_ref(&orig));
            let base = LogicalPlan::Join {
                left: Box::new(base),
                right: Box::new(base_rhs),
                kind: goose_ir::JoinKind::Regular(join_type),
                condition: None,
                schema: base_schema,
            };
            Ok((
                base,
                Some(ChainRefinement::Exists {
                    rhs_cte: rhs,
                    negated,
                }),
            ))
        } else {
            let base = LogicalPlan::Join {
                left: Box::new(base),
                right: Box::new(rhs),
                kind: goose_ir::JoinKind::Regular(join_type),
                condition: None,
                schema: base_schema,
            };
            Ok((base, None))
        }
    }

    /// Lifts one uncorrelated subquery conjunct (`Scalar`, `In`, or `Exists`) onto `base` using
    /// a non-cross permission tree built from `(guard_leaves, guard_plain)`.
    ///
    /// When `share_for_chain` is `true`, the lifted subquery output is shared via a CTE and
    /// returned so the caller can refine a single guard leaf for subsequent fallible conjuncts.
    #[stacksafe::stacksafe]
    #[expect(
        clippy::too_many_arguments,
        reason = "internal helper carries mutable rewrite state, base plan, conjunct, and guard forest"
    )]
    fn lift_one_non_cross_conjunct(
        &mut self,
        mut base: LogicalPlan,
        target: &Expr,
        kind: UncorrelatedConjunctKind<'_>,
        guard_leaves: &[LogicalPlan],
        guard_plain: &[Expr],
        verify_infallible: bool,
        share_for_chain: bool,
        filter_safe_ctes: &mut Scope,
    ) -> Result<Option<LiftedNonCrossConjunct>, IrError> {
        // Fast-path 1: `Scalar` conjunct whose scalar subqueries are all lazily guardable
        // (`Infallible` like DS06 or `CheckedTop` checked arithmetic like DS54).
        if matches!(kind, UncorrelatedConjunctKind::Scalar) {
            let mut scalar_kinds = Vec::new();
            let mut all_lazy = true;
            target.any_expr(&mut |node| {
                if let Expr::ScalarSubquery(sub) = node {
                    match classify_lazy_scalar(sub, filter_safe_ctes) {
                        Some(lazy_kind) => scalar_kinds.push(lazy_kind),
                        None => {
                            all_lazy = false;
                            return true;
                        }
                    }
                }
                false
            });
            if all_lazy && !scalar_kinds.is_empty() {
                let Some(permission) = self.build_scoped_permission_from_leaves(
                    guard_leaves,
                    guard_plain,
                    filter_safe_ctes,
                    verify_infallible,
                )?
                else {
                    return Ok(None);
                };
                let mut kind_iter = scalar_kinds.into_iter();
                let mut prepared = Vec::with_capacity(kind_iter.len());
                let rewritten = transform_expr_up(target.clone(), &mut |mut node| {
                    let Expr::ScalarSubquery(sub) = &mut node else {
                        return Ok(Transformed::no(node));
                    };
                    let lazy_kind = kind_iter.next().expect("matched scalar count");
                    let (sub_ok, sub_fail, eval) =
                        self.prepare_lazy_scalar(sub.take(), lazy_kind)?;
                    let out_field = eval.out_field().clone();
                    prepared.push((sub_ok, sub_fail, eval));
                    Ok(Transformed::yes(col_ref(&out_field)))
                })?
                .data;

                // If multiple lazily-guarded scalar subqueries appear in one conjunct, evaluate
                // `permission` at most once (gated by whether ANY subquery may fail) so
                // `permission`'s local `WithCtes` is never duplicated.
                let (shared_perm, mut single_perm) = if prepared.len() > 1 {
                    let any_field = Field::new(self.fresh(), DataType::Boolean, false)
                        .with_id(goose_ir::next_column_id());
                    let any_fail = LogicalPlan::Limit {
                        input: Box::new(LogicalPlan::Union {
                            inputs: prepared.iter().map(|(_, f, _)| f.clone()).collect(),
                            schema: Schema::new(vec![any_field]),
                        }),
                        skip: 0,
                        fetch: Some(1),
                    };
                    let mut gated = left_semi(permission, any_fail, Vec::new());
                    self.share_permission_outer(&mut gated);
                    (Some(gated), None)
                } else {
                    (None, Some(permission))
                };

                let mut shared_scalars = Vec::new();
                for (sub_ok, sub_fail, eval) in prepared {
                    let perm_source = match &shared_perm {
                        Some(shared) => shared.clone(),
                        None => single_perm.take().expect("single permission consumed once"),
                    };
                    let perm_gated = left_semi(perm_source, sub_fail, Vec::new());
                    let perm_field = Field::new(self.fresh(), DataType::Boolean, false)
                        .with_id(goose_ir::next_column_id());
                    let mut effective_perm = LogicalPlan::Limit {
                        input: Box::new(LogicalPlan::Union {
                            inputs: vec![sub_ok, perm_gated],
                            schema: Schema::new(vec![perm_field.clone()]),
                        }),
                        skip: 0,
                        fetch: Some(1),
                    };
                    let (perm_left, sub_right, out_field) = match eval {
                        PreparedLazyEval::Infallible {
                            sub2_proj,
                            out_field,
                        } => (effective_perm, *sub2_proj, out_field),
                        PreparedLazyEval::CheckedTop(top) => {
                            let PreparedCheckedTop {
                                shared_base,
                                distinct,
                                top_limit,
                                project_expr,
                                project_field,
                                output_field,
                                out_field,
                            } = *top;
                            self.share_permission_outer(&mut effective_perm);
                            let perm_orig = effective_perm.schema().field(0).clone();
                            let (perm_left, _) = self.project_fresh_cols(
                                effective_perm.clone(),
                                std::slice::from_ref(&perm_orig),
                            );
                            let guarded_base = left_semi(shared_base, effective_perm, Vec::new());
                            let real_sub2 = self.rebuild_checked_top(
                                guarded_base,
                                distinct,
                                top_limit,
                                &project_expr,
                                &project_field,
                                &output_field,
                            );
                            let real_orig = real_sub2.schema().field(0).clone();
                            let real_proj = LogicalPlan::Project {
                                input: Box::new(real_sub2),
                                exprs: vec![col_ref(&real_orig)],
                                schema: Schema::new(vec![out_field.clone()]),
                            };
                            (perm_left, real_proj, out_field)
                        }
                    };
                    let left_field = perm_left.schema().field(0).clone();
                    let single = LogicalPlan::Join {
                        left: Box::new(perm_left),
                        right: Box::new(sub_right),
                        kind: goose_ir::JoinKind::Regular(JoinType::Single),
                        condition: None,
                        schema: Schema::new(vec![left_field, out_field.clone()]),
                    };
                    let mut scalar_row = LogicalPlan::Project {
                        input: Box::new(single),
                        exprs: vec![col_ref(&out_field)],
                        schema: Schema::new(vec![out_field.clone()]),
                    };
                    if share_for_chain {
                        self.share_outer(&mut scalar_row);
                        shared_scalars.push((scalar_row.clone(), out_field.clone()));
                    }
                    let mut merged_fields = base.schema().fields.into_vec();
                    merged_fields.push(out_field);
                    base = LogicalPlan::Join {
                        left: Box::new(base.take()),
                        right: Box::new(scalar_row),
                        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                        condition: None,
                        schema: Schema::new(merged_fields),
                    };
                }
                base = wrap_filter(base, vec![rewritten.clone()]);
                let refinement = share_for_chain.then_some(ChainRefinement::Scalar {
                    scalar_ctes: shared_scalars,
                    rewritten,
                });
                return Ok(Some(LiftedNonCrossConjunct { base, refinement }));
            }
        }

        // Fast-path 2: `IN` / `EXISTS` conjunct whose subquery is infallible except for nested
        // uncorrelated lazy scalar subqueries (e.g. DS58 `d_date IN (SELECT ... WHERE w = (SELECT
        // ...))`). Keep `permission`'s helper CTEs scoped inside `effective_perm` so the
        // common safe path skips the outer fact-table existence check completely.
        let nested_lazy = match kind {
            UncorrelatedConjunctKind::In { subquery, .. }
            | UncorrelatedConjunctKind::Exists { subquery, .. } => {
                collect_nested_lazy_scalars(subquery, filter_safe_ctes)
            }
            UncorrelatedConjunctKind::Scalar => None,
        };
        if let Some(nested_scalars) = nested_lazy {
            let Some(permission) = self.build_scoped_permission_from_leaves(
                guard_leaves,
                guard_plain,
                filter_safe_ctes,
                verify_infallible,
            )?
            else {
                return Ok(None);
            };
            let mut probes = Vec::with_capacity(nested_scalars.len());
            for (inner_sub, lazy_kind) in nested_scalars {
                let (sub_ok, sub_fail, _) = self.prepare_lazy_scalar(inner_sub, lazy_kind)?;
                probes.push((sub_ok, sub_fail));
            }
            let (all_ok, any_fail) = if probes.len() == 1 {
                probes.pop().expect("single probe")
            } else {
                let any_field = Field::new(self.fresh(), DataType::Boolean, false)
                    .with_id(goose_ir::next_column_id());
                let mut any_fail = LogicalPlan::Limit {
                    input: Box::new(LogicalPlan::Union {
                        inputs: probes.into_iter().map(|(_, f)| f).collect(),
                        schema: Schema::new(vec![any_field]),
                    }),
                    skip: 0,
                    fetch: Some(1),
                };
                self.share_outer(&mut any_fail);
                let one_row = self.one_row_true();
                let all_ok = left_anti(one_row, any_fail.clone(), Vec::new());
                (all_ok, any_fail)
            };
            let perm_gated = left_semi(permission, any_fail, Vec::new());
            let perm_field = Field::new(self.fresh(), DataType::Boolean, false)
                .with_id(goose_ir::next_column_id());
            let mut effective_perm = LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Union {
                    inputs: vec![all_ok, perm_gated],
                    schema: Schema::new(vec![perm_field]),
                }),
                skip: 0,
                fetch: Some(1),
            };
            self.share_permission_outer(&mut effective_perm);

            let (base, refinement) = match kind {
                UncorrelatedConjunctKind::In { probe, subquery } => {
                    let (rhs, field) = self.plan_permitted(subquery.clone(), &effective_perm)?;
                    self.attach_in_conjunct(base, rhs, field, probe, share_for_chain)
                }
                UncorrelatedConjunctKind::Exists { subquery, negated } => self
                    .attach_exists_conjunct(
                        base,
                        subquery,
                        &effective_perm,
                        negated,
                        share_for_chain,
                    )?,
                UncorrelatedConjunctKind::Scalar => unreachable!(),
            };
            return Ok(Some(LiftedNonCrossConjunct { base, refinement }));
        }

        let Some(mut permission) = self.exists_not_false_join_tree_from_leaves(
            guard_leaves,
            guard_plain,
            filter_safe_ctes,
            verify_infallible,
        )?
        else {
            return Ok(None);
        };
        self.share_permission_outer(&mut permission);

        match kind {
            UncorrelatedConjunctKind::Scalar => {
                let mut shared_scalars = Vec::new();
                let rewritten = transform_expr_up(target.clone(), &mut |mut node| {
                    let Expr::ScalarSubquery(sub) = &mut node else {
                        return Ok(Transformed::no(node));
                    };
                    let (guarded_proj, rhs_field) = self.plan_permitted(sub.take(), &permission)?;
                    let out_field = rhs_field.with_nullable(true);
                    let perm_orig = permission.schema().field(0).clone();
                    let (perm_proj, perm_fields) = self
                        .project_fresh_cols(permission.clone(), std::slice::from_ref(&perm_orig));
                    let single = LogicalPlan::Join {
                        left: Box::new(perm_proj),
                        right: Box::new(guarded_proj),
                        kind: goose_ir::JoinKind::Regular(JoinType::Single),
                        condition: None,
                        schema: Schema::new(vec![perm_fields[0].clone(), out_field.clone()]),
                    };
                    let mut scalar_row = LogicalPlan::Project {
                        input: Box::new(single),
                        exprs: vec![col_ref(&out_field)],
                        schema: Schema::new(vec![out_field.clone()]),
                    };
                    if share_for_chain {
                        self.share_outer(&mut scalar_row);
                        shared_scalars.push((scalar_row.clone(), out_field.clone()));
                    }
                    let mut merged_fields = base.schema().fields.into_vec();
                    merged_fields.push(out_field.clone());
                    base = LogicalPlan::Join {
                        left: Box::new(base.take()),
                        right: Box::new(scalar_row),
                        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                        condition: None,
                        schema: Schema::new(merged_fields),
                    };
                    Ok(Transformed::yes(col_ref(&out_field)))
                })?
                .data;
                base = wrap_filter(base, vec![rewritten.clone()]);
                let refinement = share_for_chain.then_some(ChainRefinement::Scalar {
                    scalar_ctes: shared_scalars,
                    rewritten,
                });
                Ok(Some(LiftedNonCrossConjunct { base, refinement }))
            }
            UncorrelatedConjunctKind::In { probe, subquery } => {
                let (rhs, field) = self.plan_permitted(subquery.clone(), &permission)?;
                let (base, refinement) =
                    self.attach_in_conjunct(base, rhs, field, probe, share_for_chain);
                Ok(Some(LiftedNonCrossConjunct { base, refinement }))
            }
            UncorrelatedConjunctKind::Exists { subquery, negated } => {
                let (base, refinement) = self.attach_exists_conjunct(
                    base,
                    subquery,
                    &permission,
                    negated,
                    share_for_chain,
                )?;
                Ok(Some(LiftedNonCrossConjunct { base, refinement }))
            }
        }
    }

    /// Lifts a single-leaf scalar-subquery conjunct whose outer wrapper expression is itself
    /// fallible (e.g. `CAST(d.dseq AS INT) = (SELECT ...)`), preserving 3VL error semantics on
    /// `UNKNOWN` prior tuples and chaining cleanly into subsequent fallible conjuncts without
    /// introducing any `Cross` join.
    #[stacksafe::stacksafe]
    #[expect(
        clippy::too_many_arguments,
        reason = "internal helper threads base plan, target leaf, guard forest, and deferred 3VL checks"
    )]
    fn lift_fallible_outer_scalar_conjunct(
        &mut self,
        mut base: LogicalPlan,
        target: &Expr,
        target_leaf: usize,
        guard_leaves: &mut [LogicalPlan],
        guard_plain: &[Expr],
        verify_infallible: bool,
        refine_for_next: bool,
        prior_may_be_unknown: bool,
        post_checks: &mut Vec<(LogicalPlan, Field)>,
        filter_safe_ctes: &mut Scope,
    ) -> Result<LogicalPlan, IrError> {
        let Some(mut reduced_u) = self.reduce_not_false_for_target_leaf(
            target_leaf,
            guard_leaves,
            guard_plain,
            filter_safe_ctes,
            verify_infallible,
        )?
        else {
            unreachable!("pre-validated join forest must reduce target leaf");
        };
        self.share_outer(&mut reduced_u);
        let mut permission = self.limit_one_true(reduced_u.clone());
        self.share_permission_outer(&mut permission);

        let mut shared_scalars = Vec::new();
        let rewritten = transform_expr_up(target.clone(), &mut |mut node| {
            let Expr::ScalarSubquery(sub) = &mut node else {
                return Ok(Transformed::no(node));
            };
            let (guarded_proj, rhs_field) = self.plan_permitted(sub.take(), &permission)?;
            let out_field = rhs_field.with_nullable(true);
            let perm_orig = permission.schema().field(0).clone();
            let (perm_proj, perm_fields) =
                self.project_fresh_cols(permission.clone(), std::slice::from_ref(&perm_orig));
            let single = LogicalPlan::Join {
                left: Box::new(perm_proj),
                right: Box::new(guarded_proj),
                kind: goose_ir::JoinKind::Regular(JoinType::Single),
                condition: None,
                schema: Schema::new(vec![perm_fields[0].clone(), out_field.clone()]),
            };
            let mut scalar_row = LogicalPlan::Project {
                input: Box::new(single),
                exprs: vec![col_ref(&out_field)],
                schema: Schema::new(vec![out_field.clone()]),
            };
            self.share_outer(&mut scalar_row);
            shared_scalars.push((scalar_row.clone(), out_field.clone()));
            let mut merged_fields = base.schema().fields.into_vec();
            merged_fields.push(out_field.clone());
            base = LogicalPlan::Join {
                left: Box::new(base.take()),
                right: Box::new(scalar_row),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: None,
                schema: Schema::new(merged_fields),
            };
            Ok(Transformed::yes(col_ref(&out_field)))
        })?
        .data;
        base = wrap_filter(base, vec![rewritten.clone()]);

        let mut refined_u = self.refine_guard_leaf(reduced_u, &shared_scalars, &rewritten)?;
        if refine_for_next && prior_may_be_unknown {
            self.share_outer(&mut refined_u);
        }
        if prior_may_be_unknown {
            let cnt_field = Field::new(self.fresh(), DataType::Int64, false)
                .with_id(goose_ir::next_column_id());
            let cnt_agg = LogicalPlan::Aggregate {
                input: Box::new(refined_u.clone()),
                group_exprs: vec![],
                aggr_exprs: vec![goose_ir::count_star()],
                grouping_sets: vec![],
                default_groups: vec![],
                schema: Schema::new(vec![cnt_field.clone()]),
            };
            let out_cnt = cnt_field.with_nullable(true);
            let perm_orig = permission.schema().field(0).clone();
            let (perm_proj, perm_fields) =
                self.project_fresh_cols(permission, std::slice::from_ref(&perm_orig));
            let single = LogicalPlan::Join {
                left: Box::new(perm_proj),
                right: Box::new(cnt_agg),
                kind: goose_ir::JoinKind::Regular(JoinType::Single),
                condition: None,
                schema: Schema::new(vec![perm_fields[0].clone(), out_cnt.clone()]),
            };
            let check_row = LogicalPlan::Project {
                input: Box::new(single),
                exprs: vec![col_ref(&out_cnt)],
                schema: Schema::new(vec![out_cnt.clone()]),
            };
            post_checks.push((check_row, out_cnt));
        }
        if refine_for_next {
            guard_leaves[target_leaf] = refined_u;
        }
        Ok(base)
    }

    /// Attempts to lift a `Filter` whose leading conjuncts (possibly empty) are infallible plain
    /// equi-join or single-table predicates followed by one or more fallible uncorrelated
    /// scalar/IN/EXISTS subquery conjuncts (and any remaining infallible conjuncts) without
    /// introducing a multi-table `Cross` join.
    #[stacksafe::stacksafe]
    pub(crate) fn try_lift_with_non_cross_guard(
        &mut self,
        input: &mut LogicalPlan,
        conjuncts: &[Expr],
        original: &Schema,
        filter_safe_ctes: &mut Scope,
    ) -> Result<Option<LogicalPlan>, IrError> {
        let Some(plain_len) = conjuncts.iter().position(|e| e.any_expr(&mut is_subquery)) else {
            return Ok(None);
        };
        let (leading_plain, rest) = conjuncts.split_at(plain_len);
        if !leading_plain
            .iter()
            .all(|e| expr_is_infallible_folded(e, original, true) && !expr_contains_volatile(e))
        {
            return Ok(None);
        }
        let Some(last_fallible_idx) = rest
            .iter()
            .rposition(|e| !expr_with_subqueries_infallible(e, original, filter_safe_ctes))
        else {
            return Ok(None);
        };

        // Pre-validate the leaf forest and the entire chain `rest[0..=last_fallible_idx]` before
        // taking `input` or emitting any lifted CTEs.
        let mut guard_leaves = Vec::new();
        flatten_cross_leaves(input, &mut guard_leaves);
        if guard_leaves.len() < 2 {
            return Ok(None);
        }
        for leaf in &guard_leaves {
            if !plan_is_infallible_subquery_mut(leaf, filter_safe_ctes)
                || leaf.volatility() == goose_ir::Volatility::Volatile
            {
                return Ok(None);
            }
        }
        let mut col_to_leaf: HashMap<ColumnId, usize> = HashMap::new();
        for (idx, leaf) in guard_leaves.iter().enumerate() {
            for field in &leaf.schema().fields {
                if !field.id.is_bound() || col_to_leaf.insert(field.id, idx).is_some() {
                    return Ok(None);
                }
            }
        }

        enum Step<'a> {
            Plain(&'a Expr),
            Subquery {
                expr: &'a Expr,
                kind: UncorrelatedConjunctKind<'a>,
                refine_leaf: Option<usize>,
                fallible_outer_leaf: Option<usize>,
                prior_unknown: bool,
            },
        }

        let single_touched_leaf = |expr: &Expr| -> Option<usize> {
            match referenced_leaves(expr, &col_to_leaf)?.as_slice() {
                [] => Some(0),
                [u] => Some(*u),
                _ => None,
            }
        };

        let mut all_plain: Vec<Expr> = leading_plain.to_vec();
        let mut prior_may_be_unknown = leading_plain.iter().any(|p| p.nullable(original));
        let mut steps: Vec<Step<'_>> = Vec::with_capacity(last_fallible_idx + 1);
        for (i, expr) in rest[..=last_fallible_idx].iter().enumerate() {
            let is_last = i == last_fallible_idx;
            if !expr.any_expr(&mut is_subquery) {
                if !expr_is_infallible_folded(expr, original, true) || expr_contains_volatile(expr)
                {
                    return Ok(None);
                }
                prior_may_be_unknown |= expr.nullable(original);
                all_plain.push(expr.clone());
                steps.push(Step::Plain(expr));
                continue;
            }
            let step_prior_unknown = prior_may_be_unknown;
            let (kind, fallible_outer_leaf) =
                match UncorrelatedConjunctKind::classify(expr, original) {
                    Some(kind) => (kind, None),
                    None if is_uncorrelated_scalar_with_fallible_outer(expr) => {
                        if is_last && !step_prior_unknown {
                            (UncorrelatedConjunctKind::Scalar, None)
                        } else {
                            if expr_contains_volatile(expr) {
                                return Ok(None);
                            }
                            let Some(u) = single_touched_leaf(expr) else {
                                return Ok(None);
                            };
                            (UncorrelatedConjunctKind::Scalar, Some(u))
                        }
                    }
                    None => return Ok(None),
                };
            let refine_leaf = if is_last {
                None
            } else {
                if expr_contains_volatile(expr) {
                    return Ok(None);
                }
                let Some(u) = single_touched_leaf(expr) else {
                    return Ok(None);
                };
                Some(u)
            };
            match kind {
                UncorrelatedConjunctKind::Scalar => prior_may_be_unknown = true,
                UncorrelatedConjunctKind::In { probe, subquery } => {
                    prior_may_be_unknown |= probe.nullable(original)
                        || subquery.schema().fields.first().is_none_or(|f| f.nullable);
                }
                UncorrelatedConjunctKind::Exists { .. } => {}
            }
            steps.push(Step::Subquery {
                expr,
                kind,
                refine_leaf,
                fallible_outer_leaf,
                prior_unknown: step_prior_unknown,
            });
        }
        if !join_forest_is_acyclic(&guard_leaves, &all_plain, &col_to_leaf) {
            return Ok(None);
        }

        let mut guard_plain: Vec<Expr> = leading_plain.to_vec();
        let mut base = wrap_filter(input.take(), leading_plain.to_vec());
        let mut refined_any_leaf = false;
        let mut post_checks: Vec<(LogicalPlan, Field)> = Vec::new();
        for step in steps {
            match step {
                Step::Plain(expr) => {
                    guard_plain.push(expr.clone());
                    base = wrap_filter(base, vec![expr.clone()]);
                }
                Step::Subquery {
                    expr,
                    kind,
                    refine_leaf,
                    fallible_outer_leaf: Some(target_leaf),
                    prior_unknown,
                } => {
                    let _ = kind;
                    let refine_for_next = refine_leaf.is_some();
                    base = self.lift_fallible_outer_scalar_conjunct(
                        base,
                        expr,
                        target_leaf,
                        &mut guard_leaves,
                        &guard_plain,
                        !refined_any_leaf,
                        refine_for_next,
                        prior_unknown,
                        &mut post_checks,
                        filter_safe_ctes,
                    )?;
                    if refine_for_next {
                        refined_any_leaf = true;
                    }
                }
                Step::Subquery {
                    expr,
                    kind,
                    refine_leaf,
                    fallible_outer_leaf: None,
                    prior_unknown: _,
                } => {
                    let Some(LiftedNonCrossConjunct {
                        base: next_base,
                        refinement,
                    }) = self.lift_one_non_cross_conjunct(
                        base,
                        expr,
                        kind,
                        &guard_leaves,
                        &guard_plain,
                        !refined_any_leaf,
                        refine_leaf.is_some(),
                        filter_safe_ctes,
                    )?
                    else {
                        unreachable!("pre-validated join forest must build permission tree");
                    };
                    base = next_base;
                    if let (Some(leaf_idx), Some(refinement)) = (refine_leaf, refinement) {
                        let leaf = std::mem::replace(
                            &mut guard_leaves[leaf_idx],
                            LogicalPlan::Values {
                                schema: Schema::new(vec![]),
                                rows: vec![],
                            },
                        );
                        guard_leaves[leaf_idx] = self.apply_chain_refinement(leaf, refinement)?;
                        refined_any_leaf = true;
                    }
                }
            }
        }

        for expr in rest[last_fallible_idx + 1..].iter().cloned() {
            base = self.lift_filter_conjunct(base, expr)?;
        }
        for (check_row, out_cnt) in post_checks {
            let mut merged = base.schema().fields.into_vec();
            merged.push(out_cnt);
            base = LogicalPlan::Join {
                left: Box::new(base),
                right: Box::new(check_row),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: None,
                schema: Schema::new(merged),
            };
        }
        self.changed = true;
        Ok(Some(restore(base, original.clone())))
    }
}
