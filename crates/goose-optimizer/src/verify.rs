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

//! Plan verification with function-registry typing, and the per-rule checks that debug
//! builds run inside the optimizer.

use std::fmt;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::UnaryOp;
use goose_ir::UntypedExpr;
use goose_ir::UntypedSortExpr;
pub use goose_ir::verify::ExprTypeOracle;
pub use goose_ir::verify::Phase;
pub use goose_ir::verify::PlanVerifyError;
pub use goose_ir::verify::VerifyErrorKind;
pub use goose_ir::verify::VerifyReport;

/// Types one operator, function, aggregate, CASE or cast node with the same rules the
/// binder used, taking each non-literal child at its stored type.
pub(crate) struct RegistryTypeOracle;

pub(crate) fn is_literal_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(_) => true,
        Expr::UnaryExpr {
            op: UnaryOp::Neg,
            expr,
            ..
        } => matches!(expr.as_ref(), Expr::Literal(_)),
        _ => false,
    }
}

// An outer column carries its type through binding without a schema lookup.
// Keep literal values (including signed literals) for value-dependent signatures.
fn argument(child: &Expr) -> UntypedExpr {
    if is_literal_expr(child) {
        return child.clone().into();
    }
    UntypedExpr::OuterColumn {
        id: ColumnId::UNBOUND,
        qualifier: None,
        name: String::new(),
        data_type: child.get_type(),
        nullable: true,
        depth: 1,
    }
}

fn boxed(child: &Expr) -> Box<UntypedExpr> {
    Box::new(argument(child))
}

impl ExprTypeOracle for RegistryTypeOracle {
    fn derive_type(&self, node: &Expr) -> Result<Option<DataType>, IrError> {
        let shallow = match node {
            Expr::ExternalScalar { udf, args } => UntypedExpr::BoundExternal {
                descriptor: udf.clone(),
                args: args.iter().map(argument).collect(),
            },
            Expr::BinaryExpr {
                left, op, right, ..
            } => UntypedExpr::BinaryExpr {
                left: boxed(left),
                op: *op,
                right: boxed(right),
            },
            Expr::UnaryExpr { op, expr, .. } => UntypedExpr::UnaryExpr {
                op: *op,
                expr: boxed(expr),
            },
            Expr::Cast { expr, data_type } => UntypedExpr::Cast {
                expr: boxed(expr),
                data_type: data_type.clone(),
            },
            Expr::TryCast { expr, data_type } => UntypedExpr::TryCast {
                expr: boxed(expr),
                data_type: data_type.clone(),
            },
            Expr::ScalarFunction { func, args, .. } => UntypedExpr::ScalarFunction {
                func: *func,
                args: args.iter().map(argument).collect(),
            },
            Expr::Aggregate {
                func,
                args,
                order_by,
                distinct,
                ignore_nulls,
                limit,
                filter,
                ..
            } => {
                // Ordered sets compare the actual key with their first argument.
                if !func.valid_ordered_set(args, order_by) {
                    return Err(IrError::type_mismatch("Invalid ordered-set key"));
                }
                UntypedExpr::Aggregate {
                    func: *func,
                    args: args.iter().map(argument).collect(),
                    order_by: order_by
                        .iter()
                        .map(|s| UntypedSortExpr {
                            expr: argument(&s.expr),
                            asc: s.asc,
                            nulls_first: s.nulls_first,
                        })
                        .collect(),
                    distinct: *distinct,
                    ignore_nulls: *ignore_nulls,
                    limit: *limit,
                    filter: filter.as_deref().map(boxed),
                }
            }
            Expr::Case {
                operand,
                when_then,
                else_expr,
                ..
            } => UntypedExpr::Case {
                operand: operand.as_deref().map(boxed),
                when_then: when_then
                    .iter()
                    .map(|(w, t)| (argument(w), argument(t)))
                    .collect(),
                else_expr: else_expr.as_deref().map(boxed),
            },
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => UntypedExpr::Between {
                expr: boxed(expr),
                negated: *negated,
                low: boxed(low),
                high: boxed(high),
            },
            Expr::InList {
                expr,
                list,
                negated,
            } => UntypedExpr::InList {
                expr: boxed(expr),
                list: list.iter().map(argument).collect(),
                negated: *negated,
            },
            Expr::IsNull(_) | Expr::IsNotNull(_) => return Ok(Some(DataType::Boolean)),
            _ => return Ok(None),
        };
        let checked = goose_function::type_check(shallow, &Schema::empty())
            .map_err(|error| IrError::type_mismatch(error.to_string()))?;
        Ok(Some(checked.get_type()))
    }
}

/// Returns `true` if every subexpression of `expr` whose result type is derived by
/// [`RegistryTypeOracle`] still matches its stored `DataType`.
pub(crate) fn expr_preserves_derived_types(expr: &Expr) -> bool {
    let mut ok = true;
    expr.any_expr(&mut |node| match RegistryTypeOracle.derive_type(node) {
        Ok(Some(derived)) if derived != node.get_type() => {
            ok = false;
            true
        }
        Err(_) => {
            ok = false;
            true
        }
        _ => false,
    });
    ok
}

/// Verifies `plan` for `phase`, re-deriving every typed expression with the function registry.
pub fn verify_plan(plan: &LogicalPlan, phase: Phase) -> Result<VerifyReport, PlanVerifyError> {
    plan.verify_with(phase, &RegistryTypeOracle)
}

/// Check the rewritten plan before comparing its output with the previous contract.
/// A tighter NOT NULL declaration must first pass the plan's own schema derivation.
pub fn verify_plan_invariants(
    before: Option<&LogicalPlan>,
    after: &LogicalPlan,
    phase: Phase,
) -> Result<(), PlanVerifyError> {
    verify_plan(after, phase)?;
    if let Some(before) = before {
        after.verify_output_schema(&before.schema_ref())?;
    }
    Ok(())
}

/// A canonical-form invariant violation detected by [`verify_canonical`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CanonicalError {
    /// Operator path from the root to the violating node.
    pub path: String,
    /// Human-readable description of the violated canonical invariant.
    pub reason: String,
}

impl fmt::Display for CanonicalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.path, self.reason)
    }
}

impl std::error::Error for CanonicalError {}

fn plan_node_label(plan: &LogicalPlan) -> &'static str {
    match plan {
        LogicalPlan::TableScan(_) => "TableScan",
        LogicalPlan::Filter { .. } => "Filter",
        LogicalPlan::Project { .. } => "Project",
        LogicalPlan::Aggregate { .. } => "Aggregate",
        LogicalPlan::Join { .. } => "Join",
        LogicalPlan::Sort { .. } => "Sort",
        LogicalPlan::Limit { .. } => "Limit",
        LogicalPlan::Window { .. } => "Window",
        LogicalPlan::Union { .. } => "Union",
        LogicalPlan::Values { .. } => "Values",
        LogicalPlan::WithCtes { .. } => "WithCtes",
        LogicalPlan::CteRef { .. } => "CteRef",
        LogicalPlan::Unnest { .. } => "Unnest",
    }
}

#[stacksafe::stacksafe]
fn verify_canonical_at(plan: &LogicalPlan, path: &str) -> Result<(), CanonicalError> {
    if let Some(reason) = crate::rules::canonicalize::check_plan_node_canonical(plan) {
        return Err(CanonicalError {
            path: path.to_owned(),
            reason,
        });
    }
    match plan {
        LogicalPlan::Join { left, right, .. } => {
            verify_canonical_at(left, &format!("{path}/Join.left"))?;
            verify_canonical_at(right, &format!("{path}/Join.right"))?;
        }
        LogicalPlan::Union { inputs, .. } => {
            for (idx, input) in inputs.iter().enumerate() {
                verify_canonical_at(input, &format!("{path}/Union[{idx}]"))?;
            }
        }
        LogicalPlan::WithCtes { ctes, body } => {
            for def in ctes {
                verify_canonical_at(&def.plan, &format!("{path}/CteDef({})", def.id))?;
            }
            verify_canonical_at(body, &format!("{path}/{}", plan_node_label(body)))?;
        }
        _ => {
            for child in plan.children() {
                verify_canonical_at(child, &format!("{path}/{}", plan_node_label(child)))?;
            }
        }
    }
    Ok(())
}

/// Verifies that every operator and scalar expression in `plan` satisfies the
/// canonical invariants established by [`crate::rules::Canonicalize`].
pub fn verify_canonical(plan: &LogicalPlan) -> Result<(), CanonicalError> {
    verify_canonical_at(plan, plan_node_label(plan))
}

/// Per-pass verification gate (`-verify-each`). Enabled by default in debug/test
/// builds and opt-in in release builds via [`crate::Optimizer::with_verify_each`].
/// Verifies schema, `ColumnId`, nullability, and typing invariants after every
/// changing rule, and verifies canonical form after [`crate::rules::Canonicalize`].
/// An input that is not a valid bound plan (such as a hand-built untyped test plan)
/// cannot attribute a failure to a rule and is skipped.
#[derive(Debug, Clone)]
pub(crate) struct RuleChecks {
    enabled: std::cell::Cell<bool>,
}

impl RuleChecks {
    #[cfg(feature = "test-utils")]
    pub(crate) fn for_input(plan: &LogicalPlan) -> Self {
        Self::for_input_with_mode(plan, cfg!(debug_assertions))
    }

    pub(crate) fn for_input_with_mode(plan: &LogicalPlan, verify_each: bool) -> Self {
        let active = verify_each && verify_plan(plan, Phase::Bound).is_ok();
        Self {
            enabled: std::cell::Cell::new(active),
        }
    }

    pub(crate) fn disabled() -> Self {
        Self {
            enabled: std::cell::Cell::new(false),
        }
    }

    /// Plans observed before a rule runs, kept to report a failure.
    pub(crate) fn before(&self, plan: &LogicalPlan) -> Option<LogicalPlan> {
        self.enabled.get().then(|| plan.clone())
    }

    pub(crate) fn after(
        &self,
        rule: &str,
        before: Option<LogicalPlan>,
        after: &LogicalPlan,
        changed: bool,
    ) -> Result<(), IrError> {
        if !self.enabled.get() {
            return Ok(());
        }
        if let Some(before) = before.filter(|_| changed)
            && let Err(error) = verify_plan_invariants(Some(&before), after, Phase::Bound)
        {
            return Err(IrError::invalid_plan(format!(
                "Optimizer rule {rule} produced an invalid plan: {error}\n\
                 --- plan before {rule} ---\n{}\n--- plan after {rule} ---\n{}",
                before.display_tree(),
                after.display_tree()
            )));
        }
        if rule == "Canonicalize"
            && let Err(error) = verify_canonical(after)
        {
            return Err(IrError::invalid_plan(format!(
                "Optimizer rule {rule} left a non-canonical plan: {error}\n\
                 --- plan after {rule} ---\n{}",
                after.display_tree()
            )));
        }
        Ok(())
    }

    pub(crate) fn output(&self, plan: &LogicalPlan, check_canonical: bool) -> Result<(), IrError> {
        if !self.enabled.get() {
            return Ok(());
        }
        verify_plan(plan, Phase::Optimized)
            .map(|_| ())
            .map_err(|error| {
                IrError::invalid_plan(format!(
                    "Optimizer output is not a valid optimized plan: {error}\n{}",
                    plan.display_tree()
                ))
            })?;
        if check_canonical {
            verify_canonical(plan).map_err(|error| {
                IrError::invalid_plan(format!(
                    "Optimizer output is not in canonical form: {error}\n{}",
                    plan.display_tree()
                ))
            })?;
        }
        Ok(())
    }
}
