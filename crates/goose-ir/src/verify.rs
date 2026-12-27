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

use std::collections::HashSet;
use std::fmt;

use crate::AggFunc;
use crate::DataType;
use crate::Expr;
use crate::Field;
use crate::IrError;
use crate::JoinType;
use crate::LogicalPlan;
use crate::ScalarValue;
use crate::Schema;
use crate::WindowExpr;
use crate::plan::validate_default_groups_with_sets;
use crate::plan::validate_unnest;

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

/// A column reference that resolved by qualifier and name because no [`crate::ColumnId`]
/// connects it to its input field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NameResolution {
    pub path: String,
    pub column: String,
}

/// Facts collected by a successful verification.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VerifyReport {
    pub name_resolved: Vec<NameResolution>,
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
    /// node with `oracle`. The report lists references that still resolve by name.
    pub fn verify_with(
        &self,
        phase: Phase,
        oracle: &dyn ExprTypeOracle,
    ) -> Result<VerifyReport, PlanVerifyError> {
        Verifier::new(phase, Some(oracle)).run(self)
    }
}

enum EnclosingScope {
    Subquery(Schema),
    Lateral(Schema),
}

impl EnclosingScope {
    fn schema(&self) -> &Schema {
        match self {
            Self::Subquery(schema) | Self::Lateral(schema) => schema,
        }
    }
}

struct Verifier<'a> {
    phase: Phase,
    oracle: Option<&'a dyn ExprTypeOracle>,
    path: Vec<String>,
    /// Definitions visible to a reference, innermost last.
    ctes: Vec<(u64, Schema)>,
    /// Definitions of enclosing `WithCtes` nodes that are not complete yet.
    pending: Vec<u64>,
    /// Enclosing subquery and lateral-join left-input scopes, innermost last.
    enclosing: Vec<EnclosingScope>,
    /// Inputs before grouping, keyed by `enclosing` index for outer aggregate arguments.
    group_inputs: Vec<(usize, Schema)>,
    report: VerifyReport,
}

type Check = Result<(), PlanVerifyError>;

fn label(plan: &LogicalPlan) -> String {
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

fn column_name(qualifier: Option<&str>, name: &str, id: crate::ColumnId) -> String {
    match qualifier {
        Some(q) => format!("{q}.{name}{id}"),
        None => format!("{name}{id}"),
    }
}

fn qualified_scan_schema(spec: &crate::TableScanSpec) -> Schema {
    let mut schema = spec.schema.clone();
    for field in &mut schema.fields {
        if field.qualifier.is_none() {
            field.qualifier = Some(spec.table_name.clone());
        }
    }
    schema
}

impl<'a> Verifier<'a> {
    fn new(phase: Phase, oracle: Option<&'a dyn ExprTypeOracle>) -> Self {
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

    fn run(mut self, plan: &LogicalPlan) -> Result<VerifyReport, PlanVerifyError> {
        self.plan(plan, String::new())?;
        Ok(self.report)
    }

    fn fail(&self, kind: VerifyErrorKind) -> Check {
        Err(PlanVerifyError {
            path: self.path.join(" > "),
            kind,
        })
    }

    fn invalid(&self, error: IrError) -> Check {
        self.fail(VerifyErrorKind::InvalidNode {
            reason: error.to_string(),
        })
    }

    fn scoped(&mut self, segment: String, check: impl FnOnce(&mut Self) -> Check) -> Check {
        self.path.push(segment);
        let result = check(self);
        self.path.pop();
        result
    }

    #[stacksafe::stacksafe]
    fn plan(&mut self, plan: &LogicalPlan, edge: String) -> Check {
        self.path.push(format!("{edge}{}", label(plan)));
        let result = self.children(plan).and_then(|()| self.node(plan));
        self.path.pop();
        result
    }

    fn children(&mut self, plan: &LogicalPlan) -> Check {
        match plan {
            LogicalPlan::WithCtes { ctes, body } => {
                let (visible, pending) = (self.ctes.len(), self.pending.len());
                let mut seen = HashSet::new();
                if let Some(def) = ctes.iter().find(|def| !seen.insert(def.id)) {
                    return self.fail(VerifyErrorKind::DuplicateCte { id: def.id });
                }
                self.pending.extend(ctes.iter().map(|def| def.id));
                let mut result = Ok(());
                for def in ctes {
                    let outer = self.ctes.len();
                    if def.is_recursive() {
                        self.ctes.push((def.id, def.plan.schema()));
                    }
                    result = self.plan(&def.plan, format!("cte[{}]:", def.id));
                    self.ctes.truncate(outer);
                    if result.is_err() {
                        break;
                    }
                    if let Some(at) = self.pending[pending..].iter().position(|id| *id == def.id) {
                        self.pending.remove(pending + at);
                    }
                    self.ctes.push((def.id, def.plan.schema()));
                }
                if result.is_ok() {
                    result = self.plan(body, "body:".into());
                }
                self.ctes.truncate(visible);
                self.pending.truncate(pending);
                result
            }
            LogicalPlan::Join { left, right, .. } => {
                self.plan(left, "left:".into())?;
                self.enclosing.push(EnclosingScope::Lateral(left.schema()));
                let result = self.plan(right, "right:".into());
                self.enclosing.pop();
                result
            }
            LogicalPlan::Union { inputs, .. } => inputs
                .iter()
                .enumerate()
                .try_for_each(|(i, input)| self.plan(input, format!("[{i}]:"))),
            _ => plan.try_for_each_child(|input| self.plan(input, String::new())),
        }
    }

    fn node(&mut self, plan: &LogicalPlan) -> Check {
        // A SELECT or HAVING subquery can aggregate a column from before GROUP BY.
        let input = match plan {
            LogicalPlan::Project { input, exprs, .. }
                if exprs.iter().any(Expr::contains_subquery) =>
            {
                input
            }
            LogicalPlan::Filter { input, predicate } if predicate.contains_subquery() => input,
            _ => return self.check_node(plan),
        };
        let mut source = input.as_ref();
        while let LogicalPlan::Filter { input, .. } | LogicalPlan::Window { input, .. } = source {
            source = input;
        }
        let LogicalPlan::Aggregate { input, .. } = source else {
            return self.check_node(plan);
        };
        self.group_inputs
            .push((self.enclosing.len(), input.schema()));
        let result = self.check_node(plan);
        self.group_inputs.pop();
        result
    }

    fn check_node(&mut self, plan: &LogicalPlan) -> Check {
        match plan {
            LogicalPlan::TableScan(spec) => {
                if let Err(e) = spec.try_projected_schema() {
                    return self.invalid(e);
                }
                let full = qualified_scan_schema(spec);
                for (i, filter) in spec.filters.iter().enumerate() {
                    self.predicate(filter, &full, format!("filters[{i}]"))?;
                }
                Ok(())
            }
            LogicalPlan::Filter { input, predicate } => {
                self.predicate(predicate, &input.schema(), "predicate".into())
            }
            LogicalPlan::Project {
                input,
                exprs,
                schema,
            } => {
                let input = input.schema();
                self.exprs(exprs, &input, "exprs")?;
                let derived = exprs
                    .iter()
                    .map(|e| Field::new(e.output_name(), e.get_type(), e.nullable(&input)))
                    .collect();
                self.same_schema(schema, &Schema::new(derived))
            }
            LogicalPlan::Aggregate {
                default_groups,
                input,
                group_exprs,
                grouping_sets,
                aggr_exprs,
                schema,
            } => {
                let input = input.schema();
                self.exprs(group_exprs, &input, "group_exprs")?;
                self.exprs(aggr_exprs, &input, "aggr_exprs")?;
                if let Err(e) = validate_default_groups_with_sets(
                    default_groups,
                    group_exprs,
                    grouping_sets,
                    &input,
                    schema,
                ) {
                    return self.invalid(e);
                }
                // `validate_default_groups_with_sets` checks that synthesized rows fit the key
                // fields. Without empty grouping sets or default rows, every group has a row, so
                // an unfiltered SUM, MIN, MAX or AVG of a non-null argument is never NULL.
                let grouped = !group_exprs.is_empty()
                    && default_groups.is_empty()
                    && grouping_sets.iter().all(|s| !s.keys.is_empty());
                let nullable = |e: &Expr| match e {
                    Expr::Aggregate {
                        func:
                            AggFunc::Sum
                            | AggFunc::Min
                            | AggFunc::Max
                            | AggFunc::Avg
                            | AggFunc::AnyValue,
                        args,
                        filter: None,
                        ..
                    } if grouped => args.iter().any(|arg| arg.nullable(&input)),
                    _ => e.nullable(&input),
                };
                let mut derived = Vec::with_capacity(
                    crate::plan::agg_key_count(group_exprs.len(), grouping_sets) + aggr_exprs.len(),
                );
                for (i, e) in group_exprs.iter().enumerate() {
                    let rolled_up = !grouping_sets.is_empty()
                        && grouping_sets.iter().any(|s| !s.keys.contains(&i));
                    derived.push(Field::new(
                        e.output_name(),
                        e.get_type(),
                        e.nullable(&input) || rolled_up,
                    ));
                }
                if !grouping_sets.is_empty() {
                    let id_name = schema
                        .fields
                        .get(group_exprs.len())
                        .map_or("grouping_set_id", |f| f.name.as_str());
                    derived.push(Field::new(id_name, DataType::Int64, false));
                }
                for e in aggr_exprs {
                    derived.push(Field::new(e.output_name(), e.get_type(), nullable(e)));
                }
                self.same_schema(schema, &Schema::new(derived))
            }
            LogicalPlan::Window {
                input,
                window_exprs,
                partition_limit,
                schema,
            } => {
                let input = input.schema();
                for (i, window) in window_exprs.iter().enumerate() {
                    self.window(window, &input, i)?;
                }
                let out_names: Vec<&str> = schema
                    .fields
                    .get(input.len()..)
                    .unwrap_or(&[])
                    .iter()
                    .map(|f| f.name.as_str())
                    .collect();
                match WindowExpr::stage_schema(window_exprs, &out_names, *partition_limit, &input) {
                    Ok(derived) => self.same_schema(schema, &derived),
                    Err(e) => self.invalid(e),
                }
            }
            LogicalPlan::WithCtes { .. } => Ok(()),
            LogicalPlan::CteRef { id, schema } => {
                if let Some((_, defined)) = self.ctes.iter().rev().find(|(cte, _)| cte == id) {
                    let defined = defined.clone();
                    return self.same_schema(schema, &defined);
                }
                if self.pending.contains(id) {
                    return self.fail(VerifyErrorKind::CteCycle { id: *id });
                }
                self.fail(VerifyErrorKind::DanglingCteRef { id: *id })
            }
            LogicalPlan::Join {
                left,
                right,
                kind,
                condition,
                schema,
            } => {
                let (ls, rs) = (left.schema(), right.schema());
                let merged = ls.merge(&rs);
                if let Some(cond) = condition {
                    for part in crate::split_conjunction(cond.clone()) {
                        self.predicate(&part, &merged, "condition".into())?;
                    }
                }
                let (all_on, _) =
                    crate::plan::split_join_condition_with(condition.as_ref(), &ls, &rs, |_| true);
                self.keys(&all_on, &ls, &rs)?;
                match kind {
                    crate::JoinKind::Regular(join_type) => {
                        if *join_type == JoinType::LeftMarkIn {
                            return self.invalid(IrError::invalid_plan(
                                "LeftMarkIn join must use JoinKind::MarkIn",
                            ));
                        }
                        let mut fields =
                            join_type.output_columns(ls.fields, rs.fields.iter().cloned(), |f| {
                                f.nullable = true
                            });
                        match join_type {
                            JoinType::Single => match rs.fields.first() {
                                Some(f) => fields.push(f.clone().with_nullable(true)),
                                None => {
                                    return self.invalid(IrError::invalid_plan(
                                        "Single join needs a build column",
                                    ));
                                }
                            },
                            JoinType::LeftMark => {
                                fields.push(Field::new("mark", DataType::Boolean, false))
                            }
                            _ => {}
                        }
                        self.same_schema(schema, &Schema::new(fields))
                    }
                    crate::JoinKind::MarkIn(spec) => {
                        let pair = [(spec.left_expr.clone(), spec.right_expr.clone())];
                        self.scoped("in".into(), |v| v.keys(&pair, &ls, &rs))?;
                        let mut fields = ls.fields.into_vec();
                        fields.push(Field::new("mark", DataType::Boolean, true));
                        self.same_schema(schema, &Schema::new(fields))
                    }
                    crate::JoinKind::Asof(asof) => {
                        let (_, residual) =
                            crate::plan::split_join_condition(condition.as_ref(), &ls, &rs);
                        if residual.is_some() {
                            return self.invalid(IrError::invalid_plan(
                                "Asof join does not accept a residual filter",
                            ));
                        }
                        let times = [(asof.left_time.clone(), asof.right_time.clone())];
                        self.scoped("times".into(), |v| v.keys(&times, &ls, &rs))?;
                        let fields = JoinType::from(asof.join_type).output_columns(
                            ls.fields,
                            rs.fields,
                            |f| f.nullable = true,
                        );
                        self.same_schema(schema, &Schema::new(fields))
                    }
                }
            }
            LogicalPlan::Sort { input, exprs } => {
                let input = input.schema();
                for (i, key) in exprs.iter().enumerate() {
                    self.expr_at(&key.expr, &input, format!("exprs[{i}]"))?;
                }
                Ok(())
            }
            LogicalPlan::Limit { .. } => Ok(()),
            LogicalPlan::Union { inputs, schema } => {
                if inputs.is_empty() {
                    return self.invalid(IrError::invalid_plan("Union needs an input"));
                }
                let schemas = self.set_inputs(inputs, schema)?;
                let mut derived = schemas[0].clone();
                for other in &schemas[1..] {
                    for (field, next) in derived.fields.iter_mut().zip(&other.fields) {
                        field.nullable |= next.nullable;
                    }
                }
                self.same_schema(schema, &derived)
            }
            LogicalPlan::Values { schema, rows } => self.values(schema, rows),
            LogicalPlan::Unnest {
                mode,
                outer_on,
                input,
                exprs,
                fields,
            } => {
                let input = input.schema();
                self.exprs(exprs, &input, "exprs")?;
                if let Some(on) = outer_on {
                    let mut output = input.clone();
                    output.fields.extend_from_slice(fields);
                    self.predicate(on, &output, "outer_on".into())?;
                }
                match validate_unnest(&input, exprs, fields, outer_on.as_ref(), *mode) {
                    Ok(()) => Ok(()),
                    Err(e) => self.invalid(e),
                }
            }
        }
    }

    fn set_inputs(
        &self,
        inputs: &[LogicalPlan],
        schema: &Schema,
    ) -> Result<Vec<Schema>, PlanVerifyError> {
        let mut schemas = Vec::with_capacity(inputs.len());
        for (input, plan) in inputs.iter().enumerate() {
            let actual = plan.schema();
            if actual.len() != schema.len() {
                self.fail(VerifyErrorKind::InputWidth {
                    input,
                    expected: schema.len(),
                    actual: actual.len(),
                })?;
            }
            for (index, (field, expected)) in actual.fields.iter().zip(&schema.fields).enumerate() {
                if field.data_type != expected.data_type {
                    self.fail(VerifyErrorKind::InputType {
                        input,
                        index,
                        expected: expected.data_type.clone(),
                        actual: field.data_type.clone(),
                    })?;
                }
            }
            schemas.push(actual);
        }
        Ok(schemas)
    }

    fn values(&self, schema: &Schema, rows: &[Vec<ScalarValue>]) -> Check {
        for (row, values) in rows.iter().enumerate() {
            if values.len() != schema.len() {
                self.fail(VerifyErrorKind::ValuesWidth {
                    row,
                    expected: schema.len(),
                    actual: values.len(),
                })?;
            }
            for (index, (value, field)) in values.iter().zip(&schema.fields).enumerate() {
                if value.is_null() {
                    if !field.nullable {
                        self.fail(VerifyErrorKind::ValuesNull { row, index })?;
                    }
                    if matches!(value, ScalarValue::Null(DataType::Null)) {
                        continue;
                    }
                }
                if value.data_type() != field.data_type {
                    self.fail(VerifyErrorKind::ValuesType {
                        row,
                        index,
                        expected: field.data_type.clone(),
                        actual: value.data_type(),
                    })?;
                }
            }
        }
        Ok(())
    }

    /// Widths, types and nullability must agree. A stored field may be nullable where the
    /// derivation proves it is not, but never the reverse.
    fn same_schema(&self, stored: &Schema, derived: &Schema) -> Check {
        if stored.len() != derived.len() {
            return self.fail(VerifyErrorKind::SchemaWidth {
                stored: stored.len(),
                derived: derived.len(),
            });
        }
        for (index, (s, d)) in stored.fields.iter().zip(&derived.fields).enumerate() {
            if s.data_type != d.data_type {
                return self.fail(VerifyErrorKind::SchemaType {
                    index,
                    name: s.name.clone(),
                    stored: s.data_type.clone(),
                    derived: d.data_type.clone(),
                });
            }
            if !s.nullable && d.nullable {
                return self.fail(VerifyErrorKind::SchemaNullability {
                    index,
                    name: s.name.clone(),
                });
            }
        }
        Ok(())
    }

    fn keys(&mut self, on: &[(Expr, Expr)], left: &Schema, right: &Schema) -> Check {
        for (i, (l, r)) in on.iter().enumerate() {
            self.scoped(format!("on[{i}]"), |v| {
                v.expr(l, left)?;
                v.expr(r, right)?;
                let (lt, rt) = (l.get_type(), r.get_type());
                if DataType::super_type(&lt, &rt).is_none() {
                    return v.fail(VerifyErrorKind::IncomparableKeys {
                        left: lt,
                        right: rt,
                    });
                }
                Ok(())
            })?;
        }
        Ok(())
    }

    fn exprs(&mut self, exprs: &[Expr], schema: &Schema, slot: &str) -> Check {
        for (i, expr) in exprs.iter().enumerate() {
            self.expr_at(expr, schema, format!("{slot}[{i}]"))?;
        }
        Ok(())
    }

    fn expr_at(&mut self, expr: &Expr, schema: &Schema, slot: String) -> Check {
        self.scoped(slot, |v| v.expr(expr, schema))
    }

    fn predicate(&mut self, expr: &Expr, schema: &Schema, slot: String) -> Check {
        self.scoped(slot, |v| {
            v.expr(expr, schema)?;
            v.boolean(expr)
        })
    }

    fn boolean(&self, expr: &Expr) -> Check {
        match expr.get_type() {
            DataType::Boolean => Ok(()),
            data_type => self.fail(VerifyErrorKind::NonBooleanPredicate { data_type }),
        }
    }

    fn window(&mut self, window: &WindowExpr, input: &Schema, i: usize) -> Check {
        self.scoped(format!("window_exprs[{i}]"), |v| {
            for expr in window.expressions() {
                v.expr(expr, input)?;
            }
            if let Some(filter) = &window.filter {
                v.boolean(filter)?;
            }
            if window.data_type != DataType::Null {
                let derived = match window.field("", input) {
                    Ok(field) => field.data_type,
                    Err(e) => return v.invalid(e),
                };
                if derived != window.data_type {
                    return v.fail(VerifyErrorKind::ExprType {
                        expr: window.to_string(),
                        stored: window.data_type.clone(),
                        derived,
                    });
                }
            }
            Ok(())
        })
    }

    fn binder_only(&self, expr: &Expr) -> Option<&'static str> {
        if self.phase == Phase::Bound {
            return None;
        }
        Some(match expr {
            Expr::ScalarSubquery(_) => "scalar subquery",
            Expr::Exists { .. } => "EXISTS subquery",
            Expr::InSubquery { .. } => "IN subquery",
            Expr::OuterColumn { .. } => "outer column reference",
            _ => return None,
        })
    }

    fn expr(&mut self, expr: &Expr, schema: &Schema) -> Check {
        self.expr_in(expr, schema, false)
    }

    #[stacksafe::stacksafe]
    fn expr_in(&mut self, expr: &Expr, schema: &Schema, aggregate_arg: bool) -> Check {
        if let Some(construct) = self.binder_only(expr) {
            return self.fail(VerifyErrorKind::BinderOnly { construct });
        }
        let aggregate_arg = aggregate_arg || matches!(expr, Expr::Aggregate { .. });
        expr.try_for_each_child(|child| self.expr_in(child, schema, aggregate_arg))?;
        match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                data_type,
            } => {
                let column = column_name(qualifier.as_deref(), name, *id);
                let resolved = match schema.index_of_id(*id) {
                    Some(index) => schema.field(index).data_type.clone(),
                    None => match schema.resolve_column(*id, qualifier.as_deref(), name) {
                        Some(index) => {
                            self.note_name(&column);
                            schema.field(index).data_type.clone()
                        }
                        None => match self.lateral_type(*id, qualifier.as_deref(), name) {
                            Some(resolved) => {
                                self.note_correlated(&column);
                                resolved
                            }
                            None => return self.fail(VerifyErrorKind::UnresolvedColumn { column }),
                        },
                    },
                };
                if resolved != *data_type {
                    return self.fail(VerifyErrorKind::ColumnType {
                        column,
                        stored: data_type.clone(),
                        resolved,
                    });
                }
                Ok(())
            }
            Expr::OuterColumn {
                id,
                qualifier,
                name,
                data_type,
                depth,
                ..
            } => {
                let column = column_name(qualifier.as_deref(), name, *id);
                if *depth == 0 {
                    return self.fail(VerifyErrorKind::UnresolvedColumn { column });
                }
                // Subquery boundaries always count +1 in `depth`. Intermediate join-right
                // boundaries count +1 when bound as `LATERAL` and +0 for non-lateral joins or
                // after an enclosing dependent-join scope has been lowered.
                let mut inner_subqueries = 0usize;
                let mut inner_laterals = 0usize;
                let mut type_mismatch = None;
                for (i, enclosing) in self.enclosing.iter().enumerate().rev() {
                    let reachable = *depth > inner_subqueries
                        && *depth <= inner_subqueries + inner_laterals + 1;
                    if reachable {
                        let scope = enclosing.schema();
                        match scope.resolve_column(*id, qualifier.as_deref(), name) {
                            Some(index) if scope.field(index).data_type == *data_type => {
                                if matches!(enclosing, EnclosingScope::Lateral(_)) {
                                    self.note_correlated(&column);
                                }
                                return Ok(());
                            }
                            Some(index) => {
                                let resolved = scope.field(index).data_type.clone();
                                if id.is_bound() && scope.index_of_id(*id).is_some() {
                                    return self.fail(VerifyErrorKind::ColumnType {
                                        column,
                                        stored: data_type.clone(),
                                        resolved,
                                    });
                                }
                                type_mismatch.get_or_insert(resolved);
                            }
                            None if aggregate_arg
                                && matches!(enclosing, EnclosingScope::Subquery(_))
                                && self.group_inputs.iter().any(|(level, input)| {
                                    *level == i
                                        && input
                                            .resolve_column(*id, qualifier.as_deref(), name)
                                            .is_some_and(|idx| {
                                                input.field(idx).data_type == *data_type
                                            })
                                }) =>
                            {
                                self.note_correlated(&column);
                                return Ok(());
                            }
                            None => {}
                        }
                    }
                    match enclosing {
                        EnclosingScope::Subquery(_) => inner_subqueries += 1,
                        EnclosingScope::Lateral(_) => inner_laterals += 1,
                    }
                }
                if let Some(resolved) = type_mismatch {
                    return self.fail(VerifyErrorKind::ColumnType {
                        column,
                        stored: data_type.clone(),
                        resolved,
                    });
                }
                self.fail(VerifyErrorKind::UnresolvedColumn { column })
            }
            Expr::ScalarSubquery(subquery)
            | Expr::Exists { subquery, .. }
            | Expr::InSubquery { subquery, .. } => {
                if matches!(expr, Expr::ScalarSubquery(_)) && subquery.schema().len() != 1 {
                    return self
                        .invalid(IrError::invalid_plan("Scalar subquery requires one column"));
                }
                self.enclosing
                    .push(EnclosingScope::Subquery(schema.clone()));
                let result = self.plan(subquery, "subquery:".into());
                self.enclosing.pop();
                result
            }
            Expr::Aggregate {
                filter: Some(filter),
                ..
            } => {
                self.scoped("FILTER".into(), |v| v.boolean(filter))?;
                self.derive(expr)
            }
            _ => self.derive(expr),
        }
    }

    fn note_name(&mut self, column: &str) {
        let path = self.path.join(" > ");
        self.report.name_resolved.push(NameResolution {
            path,
            column: column.to_owned(),
        });
    }

    fn note_correlated(&mut self, column: &str) {
        let path = self.path.join(" > ");
        self.report.correlated.push(NameResolution {
            path,
            column: column.to_owned(),
        });
    }

    /// Bound plans keep a lateral join's references to its left input until decorrelation.
    fn lateral_type(
        &self,
        id: crate::ColumnId,
        qualifier: Option<&str>,
        name: &str,
    ) -> Option<DataType> {
        if self.phase != Phase::Bound {
            return None;
        }
        self.enclosing.iter().rev().find_map(|enclosing| {
            let EnclosingScope::Lateral(scope) = enclosing else {
                return None;
            };
            scope
                .resolve_column(id, qualifier, name)
                .map(|index| scope.field(index).data_type.clone())
        })
    }

    fn derive(&self, expr: &Expr) -> Check {
        let structural = match expr {
            Expr::BinaryExpr { op, .. }
                if op.is_comparison() || op.is_logical() || op.is_distinct_comparison() =>
            {
                Some(DataType::Boolean)
            }
            Expr::UnaryExpr {
                op: crate::UnaryOp::Not,
                ..
            } => Some(DataType::Boolean),
            _ => None,
        };
        let derived = match (self.oracle, structural) {
            (Some(oracle), _) => match oracle.derive_type(expr) {
                Ok(derived) => derived,
                Err(e) => {
                    return self.fail(VerifyErrorKind::ExprInvalid {
                        expr: expr.to_string(),
                        reason: e.to_string(),
                    });
                }
            },
            (None, structural) => structural,
        };
        match derived {
            Some(derived) if derived != expr.get_type() => self.fail(VerifyErrorKind::ExprType {
                expr: expr.to_string(),
                stored: expr.get_type(),
                derived,
            }),
            _ => Ok(()),
        }
    }
}
