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

//! Logical plan verification.
//!
//! [`LogicalPlan::verify`] checks the invariants that can be decided from the IR alone:
//! column references resolve against the input schema, every stored schema agrees with
//! the schema its inputs and expressions derive, predicates are Boolean, set inputs line
//! up, `VALUES` rows fit their schema and every CTE reference is defined by an enclosing
//! [`LogicalPlan::WithCtes`]. Re-deriving the type of a function or operator needs the
//! function registry, which sits above this crate, so [`LogicalPlan::verify_with`] accepts
//! an [`ExprTypeOracle`] that types one expression node at a time.

mod expr;
mod plan;

use std::fmt;

use crate::ColumnId;
use crate::DataType;
use crate::Expr;
use crate::IrError;
use crate::LogicalPlan;
use crate::Schema;

/// The pipeline stage a plan is verified for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
    /// Binder output and intermediate optimizer plans. Expression subqueries, outer
    /// references, `GROUPING`, wildcards and window function expressions are allowed.
    Bound,
    /// Optimizer output handed to physical planning. Binder-only expressions are rejected.
    Optimized,
}

/// Re-derives the result type of one expression node from the stored types of its
/// direct children.
pub trait ExprTypeOracle {
    /// Returns `Ok(None)` when the oracle does not type this kind of node.
    fn derive_type(&self, node: &Expr) -> Result<Option<DataType>, IrError>;
}

/// A plan invariant that does not hold, and the node where it fails.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanVerifyError {
    /// Operators from the root to the failing node, followed by the expression slot.
    pub path: String,
    pub kind: VerifyErrorKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifyErrorKind {
    UnresolvedColumn {
        column: String,
    },
    ColumnType {
        column: String,
        stored: DataType,
        resolved: DataType,
    },
    ExprType {
        expr: String,
        stored: DataType,
        derived: DataType,
    },
    ExprInvalid {
        expr: String,
        reason: String,
    },
    NonBooleanPredicate {
        data_type: DataType,
    },
    IncomparableKeys {
        left: DataType,
        right: DataType,
    },
    SchemaWidth {
        stored: usize,
        derived: usize,
    },
    SchemaType {
        index: usize,
        name: String,
        stored: DataType,
        derived: DataType,
    },
    /// The stored schema declares a column NOT NULL that its inputs can make NULL.
    SchemaNullability {
        index: usize,
        name: String,
    },
    /// A node schema contains a field with `ColumnId::UNBOUND`.
    UnboundSchemaColumn {
        index: usize,
        name: String,
    },
    /// Two fields in the same node schema share a [`ColumnId`].
    DuplicateSchemaColumnId {
        index: usize,
        name: String,
        id: ColumnId,
    },
    InputWidth {
        input: usize,
        expected: usize,
        actual: usize,
    },
    InputType {
        input: usize,
        index: usize,
        expected: DataType,
        actual: DataType,
    },
    ValuesWidth {
        row: usize,
        expected: usize,
        actual: usize,
    },
    ValuesType {
        row: usize,
        index: usize,
        expected: DataType,
        actual: DataType,
    },
    ValuesNull {
        row: usize,
        index: usize,
    },
    DanglingCteRef {
        id: u64,
    },
    /// A definition refers to itself or to a definition that follows it.
    CteCycle {
        id: u64,
    },
    DuplicateCte {
        id: u64,
    },
    BinderOnly {
        construct: &'static str,
    },
    InvalidNode {
        reason: String,
    },
}

impl fmt::Display for VerifyErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnresolvedColumn { column } => write!(f, "column {column} does not resolve"),
            Self::ColumnType {
                column,
                stored,
                resolved,
            } => write!(
                f,
                "column {column} stores type {stored} but resolves to {resolved}"
            ),
            Self::ExprType {
                expr,
                stored,
                derived,
            } => write!(
                f,
                "expression {expr} stores type {stored} but derives {derived}"
            ),
            Self::ExprInvalid { expr, reason } => {
                write!(f, "expression {expr} is invalid: {reason}")
            }
            Self::NonBooleanPredicate { data_type } => {
                write!(f, "predicate has type {data_type}, expected Boolean")
            }
            Self::IncomparableKeys { left, right } => {
                write!(f, "keys of type {left} and {right} are not comparable")
            }
            Self::SchemaWidth { stored, derived } => {
                write!(f, "schema has {stored} fields but derives {derived}")
            }
            Self::SchemaType {
                index,
                name,
                stored,
                derived,
            } => write!(
                f,
                "field {index} ({name}) stores type {stored} but derives {derived}"
            ),
            Self::SchemaNullability { index, name } => {
                write!(
                    f,
                    "field {index} ({name}) is declared NOT NULL but derives nullable"
                )
            }
            Self::UnboundSchemaColumn { index, name } => {
                write!(f, "field {index} ({name}) has unbound ColumnId")
            }
            Self::DuplicateSchemaColumnId { index, name, id } => {
                write!(f, "field {index} ({name}) duplicates ColumnId {id}")
            }
            Self::InputWidth {
                input,
                expected,
                actual,
            } => write!(f, "input {input} has {actual} columns, expected {expected}"),
            Self::InputType {
                input,
                index,
                expected,
                actual,
            } => write!(
                f,
                "input {input} column {index} has type {actual}, expected {expected}"
            ),
            Self::ValuesWidth {
                row,
                expected,
                actual,
            } => write!(f, "row {row} has {actual} values, expected {expected}"),
            Self::ValuesType {
                row,
                index,
                expected,
                actual,
            } => write!(
                f,
                "row {row} value {index} has type {actual}, expected {expected}"
            ),
            Self::ValuesNull { row, index } => {
                write!(f, "row {row} value {index} is NULL in a NOT NULL field")
            }
            Self::DanglingCteRef { id } => {
                write!(f, "CTE {id} is not defined by an enclosing WITH")
            }
            Self::CteCycle { id } => {
                write!(f, "CTE {id} is referenced before its definition completes")
            }
            Self::DuplicateCte { id } => write!(f, "CTE {id} is defined twice"),
            Self::BinderOnly { construct } => {
                write!(f, "{construct} must be rewritten before physical planning")
            }
            Self::InvalidNode { reason } => f.write_str(reason),
        }
    }
}

impl fmt::Display for PlanVerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} at {}", self.kind, self.path)
    }
}

impl std::error::Error for PlanVerifyError {}

/// A correlated column reference recorded during bound-phase verification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameResolution {
    pub path: String,
    pub column: String,
}

/// Facts collected by a successful verification.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerifyReport {
    /// Bound-phase references to the left input of an enclosing join (lateral) and outer
    /// references that bind to an enclosing query before its grouping, such as an outer
    /// aggregate argument. Decorrelation removes both; the optimized phase rejects them.
    pub correlated: Vec<NameResolution>,
}

impl LogicalPlan {
    /// Checks that this plan can supply the expected output types and NOT NULL guarantees.
    pub fn verify_output_schema(&self, expected: &Schema) -> Result<(), PlanVerifyError> {
        Verifier::new(Phase::Bound, None).scoped(format!("{} output", label(self)), |v| {
            v.same_schema(expected, &self.schema_ref())
        })
    }

    /// Checks the structural invariants of this plan for `phase`.
    pub fn verify(&self, phase: Phase) -> Result<(), PlanVerifyError> {
        Verifier::new(phase, None).run(self).map(|_| ())
    }

    /// Checks the structural invariants and re-derives the type of every typed expression
    /// node with `oracle`.
    pub fn verify_with(
        &self,
        phase: Phase,
        oracle: &dyn ExprTypeOracle,
    ) -> Result<VerifyReport, PlanVerifyError> {
        Verifier::new(phase, Some(oracle)).run(self)
    }
}

pub(crate) enum EnclosingScope {
    Subquery(Schema),
    Lateral(Schema),
}

impl EnclosingScope {
    pub(crate) fn schema(&self) -> &Schema {
        match self {
            Self::Subquery(schema) | Self::Lateral(schema) => schema,
        }
    }
}

pub(crate) struct Verifier<'a> {
    pub(crate) phase: Phase,
    pub(crate) oracle: Option<&'a dyn ExprTypeOracle>,
    pub(crate) path: Vec<String>,
    /// Definitions visible to a reference, innermost last.
    pub(crate) ctes: Vec<(u64, Schema)>,
    /// Definitions of enclosing `WithCtes` nodes that are not complete yet.
    pub(crate) pending: Vec<u64>,
    /// Enclosing subquery and lateral-join left-input scopes, innermost last.
    pub(crate) enclosing: Vec<EnclosingScope>,
    /// Inputs before grouping, keyed by `enclosing` index for outer aggregate arguments.
    pub(crate) group_inputs: Vec<(usize, Schema)>,
    pub(crate) report: VerifyReport,
}

pub(crate) type Check = Result<(), PlanVerifyError>;

pub(crate) fn label(plan: &LogicalPlan) -> String {
    match plan {
        LogicalPlan::Unnest { .. } => "Unnest".into(),
        LogicalPlan::Window { .. } => "Window".into(),
        LogicalPlan::WithCtes { .. } => "WithCtes".into(),
        LogicalPlan::CteRef { id, .. } => format!("CteRef({id})"),
        LogicalPlan::TableScan(spec) => format!("TableScan({})", spec.table_name),
        LogicalPlan::Filter { .. } => "Filter".into(),
        LogicalPlan::Project { .. } => "Project".into(),
        LogicalPlan::Aggregate { .. } => "Aggregate".into(),
        LogicalPlan::Join { kind, .. } => match kind {
            crate::JoinKind::Regular(join_type) => format!("Join({join_type:?})"),
            crate::JoinKind::Asof(_) => "AsofJoin".into(),
            crate::JoinKind::MarkIn(_) => "Join(LeftMarkIn)".into(),
        },
        LogicalPlan::Sort { .. } => "Sort".into(),
        LogicalPlan::Limit { .. } => "Limit".into(),
        LogicalPlan::Union { .. } => "Union".into(),
        LogicalPlan::Values { .. } => "Values".into(),
    }
}

impl<'a> Verifier<'a> {
    pub(crate) fn new(phase: Phase, oracle: Option<&'a dyn ExprTypeOracle>) -> Self {
        Self {
            phase,
            oracle,
            path: Vec::new(),
            ctes: Vec::new(),
            pending: Vec::new(),
            enclosing: Vec::new(),
            group_inputs: Vec::new(),
            report: VerifyReport::default(),
        }
    }

    pub(crate) fn run(mut self, plan: &LogicalPlan) -> Result<VerifyReport, PlanVerifyError> {
        self.plan(plan, String::new())?;
        Ok(self.report)
    }

    pub(crate) fn fail(&self, kind: VerifyErrorKind) -> Check {
        Err(PlanVerifyError {
            path: self.path.join(" > "),
            kind,
        })
    }

    pub(crate) fn invalid(&self, error: IrError) -> Check {
        self.fail(VerifyErrorKind::InvalidNode {
            reason: error.to_string(),
        })
    }

    pub(crate) fn scoped(
        &mut self,
        segment: String,
        check: impl FnOnce(&mut Self) -> Check,
    ) -> Check {
        self.path.push(segment);
        let result = check(self);
        self.path.pop();
        result
    }
}
