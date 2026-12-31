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

//! Structural checks for a completed physical plan. Expressions bind with the
//! executor's column rule, and layouts use the distributed property model.

use std::collections::HashMap;
use std::fmt;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::Schema;
use goose_ir::SortExpr;

use crate::expr_compile::ExprCompiler;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_join::emits_build_after_probe;
use crate::planner::PhysicalPlan as P;
use crate::planner::PhysicalPlan;
use crate::planner::properties::CteDeliveredMap;
use crate::planner::properties::DeliveredDist;
use crate::planner::properties::DeliveredProps;
use crate::planner::properties::DistributionReq;
use crate::planner::properties::JoinAlignment;
use crate::planner::properties::OrderKeyProp;
use crate::planner::properties::OrderReq;
use crate::planner::properties::PhysicalLayout;
use crate::planner::properties::PropKey;
use crate::planner::properties::derive_delivered_from_children;
use crate::planner::properties::distribution_from_children;
use crate::planner::properties::input_layout_requirement;
use crate::planner::properties::order_satisfies;
use crate::planner::properties::remap_cte_delivered;

/// The first violated invariant and the operator path that contains it.
#[derive(Debug, Clone, PartialEq)]
pub struct VerifyError {
    /// Operators from the root. Each step below the root names its input position.
    pub path: String,
    pub kind: VerifyErrorKind,
}

#[derive(Debug, Clone, PartialEq)]
pub enum VerifyErrorKind {
    /// A column reference does not bind to the operator input.
    UnresolvedColumn {
        context: &'static str,
        column: String,
    },
    /// The references bind, but the expression has no type over the input.
    InvalidExpr {
        context: &'static str,
        message: String,
    },

    /// A produced type differs from the declared output field.
    TypeMismatch {
        context: &'static str,
        index: usize,
        declared: DataType,
        produced: DataType,
    },
    /// Two lists that must align differ in length.
    WidthMismatch {
        context: &'static str,
        expected: usize,
        actual: usize,
    },
    /// A positional reference is outside its list.
    IndexOutOfRange {
        context: &'static str,
        index: usize,
        len: usize,
    },

    /// The input layout does not satisfy the operator without another exchange.
    MissingExchange {
        operator: &'static str,
        required: String,
        delivered: String,
    },
    /// A replicated input reaches an operator that would emit each row on every worker.
    ReplicatedInput {
        operator: &'static str,
    },
    /// An exchange below an ordered producer gives its rows several producers.
    OrderedProducerNotSingle,
    /// An operator or root query requires an output ordering not delivered by its input.
    OrderingUnsatisfied {
        operator: &'static str,
        required: String,
        delivered: String,
    },

    DanglingCteRef {
        id: u64,
    },
    CteCycle {
        id: u64,
    },
    /// A `CteRef` declares a partitioning contract that contradicts its enclosing
    /// `PhysicalCteDef`'s actual delivered distribution.
    CteContractMismatch {
        id: u64,
        declared: String,
        delivered: String,
    },
}

impl fmt::Display for VerifyErrorKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnresolvedColumn { context, column } => {
                write!(f, "{context}: column {column} is not in the input")
            }
            Self::InvalidExpr { context, message } => write!(f, "{context}: {message}"),
            Self::TypeMismatch {
                context,
                index,
                declared,
                produced,
            } => write!(
                f,
                "{context} {index}: declared {declared}, produced {produced}"
            ),
            Self::WidthMismatch {
                context,
                expected,
                actual,
            } => write!(f, "{context}: expected {expected} entries, found {actual}"),
            Self::IndexOutOfRange {
                context,
                index,
                len,
            } => write!(f, "{context}: index {index} is outside {len} entries"),
            Self::MissingExchange {
                operator,
                required,
                delivered,
            } => write!(
                f,
                "{operator} requires {required}, input delivers {delivered}"
            ),
            Self::ReplicatedInput { operator } => {
                write!(f, "{operator} reads a replicated input")
            }
            Self::OrderedProducerNotSingle => {
                write!(f, "Ordered producer contains an exchange")
            }
            Self::DanglingCteRef { id } => write!(f, "CTE {id} has no enclosing definition"),
            Self::CteCycle { id } => write!(f, "CTE {id} depends on itself"),
            Self::CteContractMismatch {
                id,
                declared,
                delivered,
            } => write!(
                f,
                "CTE {id} declares partitioning {declared}, but definition delivers {delivered}"
            ),
            Self::OrderingUnsatisfied {
                operator,
                required,
                delivered,
            } => write!(
                f,
                "{operator} requires ordering [{required}], input delivers [{delivered}]"
            ),
        }
    }
}

impl fmt::Display for VerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} at {}", self.kind, self.path)
    }
}

impl std::error::Error for VerifyError {}

type Check = Result<(), VerifyErrorKind>;

fn width(context: &'static str, expected: usize, actual: usize) -> Check {
    if expected == actual {
        Ok(())
    } else {
        Err(VerifyErrorKind::WidthMismatch {
            context,
            expected,
            actual,
        })
    }
}

fn in_range(context: &'static str, index: usize, len: usize) -> Check {
    if index < len {
        Ok(())
    } else {
        Err(VerifyErrorKind::IndexOutOfRange {
            context,
            index,
            len,
        })
    }
}

fn same_type(
    context: &'static str,
    index: usize,
    declared: &DataType,
    produced: &DataType,
) -> Check {
    if declared == produced {
        Ok(())
    } else {
        Err(VerifyErrorKind::TypeMismatch {
            context,
            index,
            declared: declared.clone(),
            produced: produced.clone(),
        })
    }
}

fn invalid(context: &'static str) -> impl Fn(goose_ir::IrError) -> VerifyErrorKind {
    move |err| VerifyErrorKind::InvalidExpr {
        context,
        message: err.to_string(),
    }
}

/// Every column reference binds to the input the way compiled expressions bind it.
/// When every field in `schema` carries a bound `ColumnId`, a bound column reference
/// whose `ColumnId` is absent from `schema` is rejected without falling back to bare name.
fn resolve(context: &'static str, expr: &Expr, schema: &Schema) -> Check {
    let all_fields_bound = !schema.is_empty() && schema.fields.iter().all(|f| f.id.is_bound());
    let mut missing = None;
    expr.any_expr(&mut |e| match e {
        Expr::Column {
            id,
            qualifier,
            name,
            ..
        } => {
            let strict_id_missing =
                id.is_bound() && all_fields_bound && !schema.fields.iter().any(|f| f.id == *id);
            if strict_id_missing
                || schema
                    .resolve_column(*id, qualifier.as_deref(), name)
                    .is_none()
            {
                let base = qualifier
                    .as_ref()
                    .map_or_else(|| name.clone(), |qualifier| format!("{qualifier}.{name}"));
                missing = Some(if strict_id_missing {
                    format!("{base}{id}")
                } else {
                    base
                });
                true
            } else {
                false
            }
        }
        _ => false,
    });
    missing.map_or(Ok(()), |column| {
        Err(VerifyErrorKind::UnresolvedColumn { context, column })
    })
}

fn bind(context: &'static str, expr: &Expr, schema: &Schema) -> Result<DataType, VerifyErrorKind> {
    resolve(context, expr, schema)?;
    expr.data_type(schema).map_err(invalid(context))
}

fn predicate(context: &'static str, expr: &Expr, schema: &Schema) -> Check {
    match bind(context, expr, schema)? {
        DataType::Boolean | DataType::Null => Ok(()),
        produced => same_type(context, 0, &DataType::Boolean, &produced),
    }
}

/// Output types come from the compiled program, which wraps its columns in the declared schema.
fn outputs(context: &'static str, exprs: &[Expr], input: &Schema, schema: &Schema) -> Check {
    width(context, schema.len(), exprs.len())?;
    for expr in exprs {
        resolve(context, expr, input)?;
    }
    // Verification is registry-free. Validate every non-external sibling
    // through ExprCompiler::compile as usual, and verify external expressions
    // against their declared descriptor types (re-checked against restore at
    // pipeline compilation).
    if exprs.iter().any(Expr::contains_external) {
        let mut builtin_indices = Vec::new();
        let mut builtin_exprs = Vec::new();
        for (i, (field, expr)) in schema.fields.iter().zip(exprs).enumerate() {
            if expr.contains_external() {
                let produced = expr.data_type(input).map_err(invalid(context))?;
                same_type(context, i, &field.data_type, &produced)?;
            } else {
                builtin_indices.push(i);
                builtin_exprs.push(expr.clone());
            }
        }
        if !builtin_exprs.is_empty() {
            let program = ExprCompiler::compile(&builtin_exprs, input, None).map_err(|err| {
                VerifyErrorKind::InvalidExpr {
                    context,
                    message: err.message.clone(),
                }
            })?;
            for (i, produced) in builtin_indices.into_iter().zip(program.output_types()) {
                same_type(context, i, &schema.fields[i].data_type, produced)?;
            }
        }
        return Ok(());
    }
    let program =
        ExprCompiler::compile(exprs, input, None).map_err(|err| VerifyErrorKind::InvalidExpr {
            context,
            message: err.message.clone(),
        })?;
    for (i, (field, produced)) in schema.fields.iter().zip(program.output_types()).enumerate() {
        same_type(context, i, &field.data_type, produced)?;
    }
    Ok(())
}

fn same_layout(context: &'static str, produced: &Schema, declared: &Schema) -> Check {
    width(context, declared.len(), produced.len())?;
    for (i, (p, d)) in produced.fields.iter().zip(&declared.fields).enumerate() {
        same_type(context, i, &d.data_type, &p.data_type)?;
    }
    Ok(())
}

fn join_keys(on: &[(Expr, Expr)], left: &Schema, right: &Schema) -> Check {
    for (l, r) in on {
        bind("Join left key", l, left)?;
        bind("Join right key", r, right)?;
    }
    Ok(())
}

fn join_output(
    join_type: JoinType,
    left: &Schema,
    right: &Schema,
    projection: Option<&(Vec<usize>, Vec<usize>)>,
    schema: &Schema,
) -> Check {
    let types = |s: &Schema, idx: &[usize], context: &'static str| {
        idx.iter()
            .map(|&i| {
                in_range(context, i, s.len())?;
                Ok(s.field(i).data_type.clone())
            })
            .collect::<Result<Vec<_>, VerifyErrorKind>>()
    };
    let produced = if join_type.appends_subquery_value() {
        // The probe row is kept whole and gains the mark or the scalar value.
        let mut produced: Vec<_> = left.fields.iter().map(|f| f.data_type.clone()).collect();
        produced.push(match join_type {
            JoinType::Single => {
                in_range("Join scalar value", 0, right.len())?;
                right.field(0).data_type.clone()
            }
            _ => DataType::Boolean,
        });
        produced
    } else {
        let all = |s: &Schema| (0..s.len()).collect::<Vec<_>>();
        let (l, r) = projection.map_or_else(|| (all(left), all(right)), Clone::clone);
        join_type.output_columns(
            types(left, &l, "Join left output")?,
            types(right, &r, "Join right output")?,
            |_| {},
        )
    };
    width("Join output", schema.len(), produced.len())?;
    for (i, (field, produced)) in schema.fields.iter().zip(&produced).enumerate() {
        same_type("Join output", i, &field.data_type, produced)?;
    }
    Ok(())
}

/// Binding, arity and declared output types of one operator over its inputs.
fn shape(plan: &P) -> Check {
    match plan {
        P::Scan { spec } => {
            let table = &spec.schema;
            for &i in spec.projection.iter().flatten() {
                in_range("Scan projection", i, table.len())?;
            }
            for set in &spec.key_sets {
                in_range("Scan key set", set.slot, table.len())?;
            }
            // Pushed filters may read unprojected columns under the table qualifier.
            let mut qualified = table.clone();
            for field in &mut qualified.fields {
                field
                    .qualifier
                    .get_or_insert_with(|| spec.table_name.clone());
            }
            for filter in &spec.filters {
                predicate("Scan filter", filter, &qualified)?;
            }
        }
        P::Values { schema, rows } => {
            for row in rows {
                width("Values row", schema.len(), row.len())?;
            }
        }
        P::Filter {
            input,
            predicate: p,
        } => predicate("Filter predicate", p, &input.schema_ref())?,
        P::Project {
            input,
            exprs,
            schema,
        } => outputs("Project", exprs, &input.schema_ref(), schema)?,
        P::HashAgg {
            default_key_positions,
            default_groups,
            input,
            group_exprs,
            aggr_exprs,
            mode,
            schema,
        } => {
            let input = input.schema_ref();
            for &i in default_key_positions {
                in_range("Aggregate default key position", i, group_exprs.len())?;
            }
            for row in default_groups {
                width("Aggregate default group", group_exprs.len(), row.len())?;
            }
            let keys = group_exprs
                .iter()
                .map(|e| bind("Aggregate group key", e, &input))
                .collect::<Result<Vec<_>, _>>()?;
            // A final phase reads partial states by position, not by argument.
            if matches!(mode, HashAggMode::Single | HashAggMode::Partial) {
                for aggregate in aggr_exprs {
                    resolve("Aggregate", aggregate, &input)?;
                }
            }
            if matches!(
                mode,
                HashAggMode::Single | HashAggMode::Partial | HashAggMode::Final
            ) {
                if schema.len() < keys.len() {
                    width("Aggregate output", keys.len(), schema.len())?;
                }
                for (i, (field, key)) in schema.fields.iter().zip(&keys).enumerate() {
                    same_type("Aggregate group key", i, &field.data_type, key)?;
                }
            }
            if matches!(mode, HashAggMode::Single | HashAggMode::Final) {
                width(
                    "Aggregate output",
                    keys.len() + aggr_exprs.len(),
                    schema.len(),
                )?;
            }
        }
        P::HashJoin {
            left,
            right,
            join_type,
            on,
            null_equals_null,
            filter,
            schema,
            output_projection,
            ..
        } => {
            let (ls, rs) = (left.schema_ref(), right.schema_ref());
            join_keys(on, &ls, &rs)?;
            if !null_equals_null.is_empty() {
                width("Join null equality flags", on.len(), null_equals_null.len())?;
            }
            if let Some(filter) = filter {
                predicate("Join filter", filter, &ls.merge(&rs))?;
            }
            join_output(*join_type, &ls, &rs, output_projection.as_ref(), schema)?;
        }
        P::AsofJoin {
            left,
            right,
            join_type,
            on,
            left_time,
            right_time,
            schema,
            output_projection,
            ..
        } => {
            let (ls, rs) = (left.schema_ref(), right.schema_ref());
            join_keys(on, &ls, &rs)?;
            bind("As-of left time", left_time, &ls)?;
            bind("As-of right time", right_time, &rs)?;
            join_output(
                JoinType::from(*join_type),
                &ls,
                &rs,
                output_projection.as_ref(),
                schema,
            )?;
        }
        P::Sort { input, exprs } | P::TopN { input, exprs, .. } => {
            if exprs.is_empty() && matches!(plan, P::TopN { .. }) {
                width("TopN keys", 1, 0)?;
            }
            let input = input.schema_ref();
            for key in exprs {
                bind("Sort key", &key.expr, &input)?;
            }
        }
        P::Window {
            input,
            window_exprs,
            schema,
            ..
        } => {
            let input = input.schema_ref();
            width(
                "Window output",
                input.len() + window_exprs.len(),
                schema.len(),
            )?;
            for (i, (field, declared)) in input.fields.iter().zip(&schema.fields).enumerate() {
                same_type(
                    "Window input column",
                    i,
                    &declared.data_type,
                    &field.data_type,
                )?;
            }
            for (i, w) in window_exprs.iter().enumerate() {
                let order = w.order_by.iter().map(|k| &k.expr);
                for e in w.args.iter().chain(&w.partition_by).chain(order) {
                    resolve("Window expression", e, &input)?;
                }
                if let Some(filter) = &w.filter {
                    resolve("Window filter", filter, &input)?;
                }
                let slot = input.len() + i;
                let field = w
                    .field(&schema.field(slot).name, &input)
                    .map_err(invalid("Window expression"))?;
                same_type(
                    "Window output",
                    slot,
                    &schema.field(slot).data_type,
                    &field.data_type,
                )?;
            }
        }
        P::Expand {
            input,
            projections,
            schema,
        } => {
            let input = input.schema_ref();
            for projection in projections {
                width("Expand projection", schema.len(), projection.len())?;
                for e in projection {
                    resolve("Expand projection", e, &input)?;
                }
            }
            goose_ir::plan::validate_expand_schema(&input, projections, schema)
                .map_err(invalid("Expand"))?;
        }
        P::Unnest {
            mode,
            outer_on,
            input,
            exprs,
            fields,
        } => {
            let input = input.schema_ref();
            for e in exprs {
                resolve("Unnest", e, &input)?;
            }
            if let Some(on) = outer_on {
                let mut output = Schema::clone(&input);
                output.fields.extend_from_slice(fields);
                resolve("Unnest condition", on, &output)?;
            }
            goose_ir::plan::validate_unnest(&input, exprs, fields, outer_on.as_ref(), *mode)
                .map_err(invalid("Unnest"))?;
        }
        P::Union { inputs, schema } => {
            for input in inputs {
                same_layout("Set input column", &input.schema_ref(), schema)?;
            }
        }
        P::Exchange {
            input,
            partitioning,
        } => match partitioning {
            Partitioning::Hash(_, 0) | Partitioning::RoundRobin(0) => {
                width("Exchange partitions", 1, 0)?;
            }
            Partitioning::Hash(keys, _) => {
                let input = input.schema_ref();
                for key in keys {
                    bind("Exchange key", key, &input)?;
                }
            }
            Partitioning::RoundRobin(_) | Partitioning::Single | Partitioning::Broadcast => {}
        },
        P::WithCtes { .. }
        | P::CteRef { .. }
        | P::EmptyRelation { .. }
        | P::Limit { .. }
        | P::Distinct { .. }
        | P::OrderedProducer { .. }
        | P::ExchangeSource { .. }
        | P::Sink { .. } => {}
        P::RecursiveUnion {
            base, step, schema, ..
        } => {
            for branch in [base, step] {
                same_layout("RecursiveUnion", &branch.schema_ref(), schema)?;
            }
        }
    }
    Ok(())
}

fn operator_name(plan: &P) -> &'static str {
    match plan {
        P::Unnest { .. } => "Unnest",
        P::Expand { .. } => "Expand",
        P::Window { .. } => "Window",
        P::WithCtes { .. } => "WithCtes",
        P::CteRef { .. } => "CteRef",
        P::RecursiveUnion { .. } => "RecursiveUnion",
        P::Scan { .. } => "Scan",
        P::Values { .. } => "Values",
        P::EmptyRelation { .. } => "EmptyRelation",
        P::Filter { .. } => "Filter",
        P::Project { .. } => "Project",
        P::HashAgg { .. } => "HashAgg",
        P::HashJoin { .. } => "HashJoin",
        P::AsofJoin { .. } => "AsofJoin",
        P::Sort { .. } => "Sort",
        P::TopN { .. } => "TopN",
        P::Limit { .. } => "Limit",
        P::Distinct { .. } => "Distinct",
        P::Union { .. } => "Union",
        P::Exchange { .. } => "Exchange",
        P::OrderedProducer { .. } => "OrderedProducer",
        P::ExchangeSource { .. } => "ExchangeSource",
        P::Sink { .. } => "Sink",
    }
}

struct Definition {
    id: u64,
    path: String,
    schema: Schema,
    uses: Vec<usize>,
    delivered: Option<DeliveredProps>,
}

struct PendingCteCheck {
    def_idx: usize,
    ref_path: String,
    ref_schema: Schema,
    declared: Partitioning,
}

struct Verifier {
    workers: usize,
    /// Depth inside ordered producers, whose input runs as one local stream.
    local: usize,
    scope: HashMap<u64, usize>,
    definitions: Vec<Definition>,
    evaluating: Vec<usize>,
    pending_cte_checks: Vec<PendingCteCheck>,
}

impl Verifier {
    fn child(
        &mut self,
        plan: &P,
        parent: &str,
        i: usize,
    ) -> Result<(PhysicalLayout, DeliveredProps), VerifyError> {
        self.node(plan, &format!("{parent}/{i}:{}", operator_name(plan)))
    }

    fn cte_env(&self) -> CteDeliveredMap {
        let mut map = CteDeliveredMap::new();
        for (&id, &idx) in &self.scope {
            if let Some(def) = self.definitions.get(idx)
                && let Some(del) = &def.delivered
            {
                map.insert(id, (def.schema.clone(), del.clone()));
            }
        }
        map
    }

    fn check_cte_contract(
        &self,
        def: &Definition,
        ref_schema: &Schema,
        declared: &Partitioning,
    ) -> Check {
        let Some(def_delivered) = &def.delivered else {
            return Ok(());
        };
        let remapped = remap_cte_delivered(def_delivered, &def.schema, ref_schema, None);
        let ok = match declared {
            Partitioning::Broadcast => matches!(remapped.dist, DeliveredDist::Broadcast),
            Partitioning::Single => matches!(remapped.dist, DeliveredDist::Single),
            Partitioning::RoundRobin(w) => {
                matches!(remapped.dist, DeliveredDist::RoundRobin(dw) if dw == *w)
            }
            Partitioning::Hash(keys, w) => {
                let prop_keys = keys
                    .iter()
                    .map(|e| PropKey::from_expr(e, ref_schema))
                    .collect();
                let req = DistributionReq::HashExact {
                    keys: prop_keys,
                    workers: *w,
                };
                remapped
                    .dist
                    .satisfies(&req, self.workers, ref_schema, None)
            }
        };
        if ok {
            Ok(())
        } else {
            Err(VerifyErrorKind::CteContractMismatch {
                id: def.id,
                declared: declared.to_string(),
                delivered: remapped.dist.format_with_schema(ref_schema),
            })
        }
    }

    #[stacksafe::stacksafe]
    fn node(
        &mut self,
        plan: &P,
        path: &str,
    ) -> Result<(PhysicalLayout, DeliveredProps), VerifyError> {
        let fail = |kind| VerifyError {
            path: path.to_owned(),
            kind,
        };
        shape(plan).map_err(fail)?;
        let mut children = Vec::new();
        let mut child_props = Vec::new();
        match plan {
            // Bind like the stage compiler: every name in the list is visible to each
            // definition, except that a definition sees an outer namesake instead of itself.
            P::WithCtes { ctes, body } => {
                let outer = self.scope.clone();
                let start = self.definitions.len();
                let pending_start = self.pending_cte_checks.len();
                for (i, cte) in ctes.iter().enumerate() {
                    self.definitions.push(Definition {
                        id: cte.id,
                        path: format!("{path}/{i}:{}", operator_name(&cte.plan)),
                        schema: cte.plan.schema(),
                        uses: Vec::new(),
                        delivered: None,
                    });
                    self.scope.insert(cte.id, start + i);
                }
                for (i, cte) in ctes.iter().enumerate() {
                    if let Some(&namesake) = outer.get(&cte.id) {
                        self.scope.insert(cte.id, namesake);
                    }
                    self.evaluating.push(start + i);
                    let res = self.child(&cte.plan, path, i);
                    self.evaluating.pop();
                    self.scope.insert(cte.id, start + i);
                    let (layout, delivered) = res?;
                    self.definitions[start + i].delivered = Some(delivered.clone());
                    children.push(layout);
                    child_props.push(delivered);
                }
                let (body_layout, body_props) = self.child(body, path, ctes.len())?;
                children.push(body_layout);
                child_props.push(body_props);
                // Validate any forward CTE references resolved during this WithCtes block.
                let pending: Vec<_> = self.pending_cte_checks.drain(pending_start..).collect();
                for chk in pending {
                    self.check_cte_contract(
                        &self.definitions[chk.def_idx],
                        &chk.ref_schema,
                        &chk.declared,
                    )
                    .map_err(|kind| VerifyError {
                        path: chk.ref_path,
                        kind,
                    })?;
                }
                self.scope = outer;
            }
            P::OrderedProducer { input } => {
                let mut exchanged = false;
                input.visit(&mut |p| {
                    exchanged |= matches!(p, P::Exchange { .. } | P::ExchangeSource { .. });
                });
                if exchanged {
                    return Err(fail(VerifyErrorKind::OrderedProducerNotSingle));
                }
                self.local += 1;
                let checked = self.child(input, path, 0);
                self.local -= 1;
                let (_, inner_props) = checked?;
                let delivered = DeliveredProps {
                    workers: self.workers.max(1),
                    dist: DeliveredDist::Single,
                    order: inner_props.order,
                    local_only: true,
                };
                return Ok((PhysicalLayout::Single, delivered));
            }
            P::RecursiveUnion {
                id,
                base,
                step,
                schema,
                ..
            } => {
                let outer = self.scope.clone();
                self.local += 1;
                children.push(self.child(base, path, 0)?.0);
                self.scope.insert(*id, self.definitions.len());
                self.definitions.push(Definition {
                    id: *id,
                    path: path.to_owned(),
                    schema: schema.clone(),
                    uses: Vec::new(),
                    delivered: None,
                });
                children.push(self.child(step, path, 1)?.0);
                self.local -= 1;
                self.scope = outer;
                return Ok((
                    PhysicalLayout::Single,
                    DeliveredProps::single(self.workers.max(1)),
                ));
            }
            P::CteRef {
                id,
                schema,
                partitioning,
            } => {
                let Some(&definition) = self.scope.get(id) else {
                    return Err(fail(VerifyErrorKind::DanglingCteRef { id: *id }));
                };
                if let Some(&user) = self.evaluating.last() {
                    self.definitions[user].uses.push(definition);
                }
                same_layout("CTE column", &self.definitions[definition].schema, schema)
                    .map_err(fail)?;
                if self.workers > 1
                    && self.local == 0
                    && let Some(declared) = partitioning
                {
                    if self.definitions[definition].delivered.is_some() {
                        self.check_cte_contract(&self.definitions[definition], schema, declared)
                            .map_err(fail)?;
                    } else {
                        self.pending_cte_checks.push(PendingCteCheck {
                            def_idx: definition,
                            ref_path: path.to_owned(),
                            ref_schema: schema.clone(),
                            declared: declared.clone(),
                        });
                    }
                }
            }
            plan => {
                let mut inputs = Vec::new();
                plan.for_each_child(|c| inputs.push(c));
                for (i, input) in inputs.into_iter().enumerate() {
                    let (layout, delivered) = self.child(input, path, i)?;
                    children.push(layout);
                    child_props.push(delivered);
                }
            }
        }
        let cte_env = self.cte_env();
        let effective_workers = if self.local > 0 { 1 } else { self.workers };
        let delivered =
            derive_delivered_from_children(plan, &child_props, effective_workers, &cte_env, None);
        if self.workers <= 1 || self.local > 0 {
            return Ok((PhysicalLayout::Single, delivered));
        }
        let dist = self.layout(plan, &children).map_err(fail)?;
        Ok((dist, delivered))
    }

    /// Mirror the distributed stage check: each operator must accept the
    /// layouts its inputs deliver without a corrective exchange.
    fn layout(
        &self,
        plan: &P,
        children: &[PhysicalLayout],
    ) -> Result<PhysicalLayout, VerifyErrorKind> {
        let workers = self.workers;
        let missing = |operator, required: &Partitioning, delivered: &PhysicalLayout| {
            VerifyErrorKind::MissingExchange {
                operator,
                required: required.to_string(),
                delivered: format!("{delivered:?}"),
            }
        };
        let requirement = input_layout_requirement(plan, workers);
        if let Some((part, subset, operator)) = requirement {
            if let Some(input) = plan.unary_input()
                && !children[0].colocates(&input.schema_ref(), &part, subset)
            {
                return Err(missing(operator, &part, &children[0]));
            }
        } else {
            match plan {
                P::Filter { .. } | P::Project { .. }
                    if children[0] == PhysicalLayout::Broadcast =>
                {
                    return Ok(PhysicalLayout::Broadcast);
                }
                P::Union { .. } if children.contains(&PhysicalLayout::Broadcast) => {
                    return Err(VerifyErrorKind::ReplicatedInput {
                        operator: "Union branch",
                    });
                }
                P::HashJoin { .. } | P::AsofJoin { .. } => self.join(plan, children)?,
                P::Exchange { .. } if children[0] == PhysicalLayout::Broadcast => {
                    return Err(VerifyErrorKind::ReplicatedInput {
                        operator: "Exchange",
                    });
                }
                p if p.unary_input().is_some() && children[0] == PhysicalLayout::Broadcast => {
                    return Err(VerifyErrorKind::ReplicatedInput {
                        operator: operator_name(p),
                    });
                }
                _ => {}
            }
        }
        Ok(distribution_from_children(plan, |i, _| children[i].clone()))
    }

    /// A join needs a replicated build its type can probe, two gathered inputs,
    /// or both sides hash-partitioned on corresponding keys.
    fn join(&self, plan: &P, children: &[PhysicalLayout]) -> Check {
        let (left, right, on, broadcast_right, broadcast_left) = match plan {
            P::HashJoin {
                left,
                right,
                on,
                join_type,
                ..
            } => (
                left,
                right,
                on,
                !emits_build_after_probe(*join_type),
                matches!(
                    join_type,
                    JoinType::Inner | JoinType::Right | JoinType::Cross | JoinType::RightSemi
                ),
            ),
            P::AsofJoin {
                left, right, on, ..
            } => (left, right, on, true, false),
            _ => return Ok(()),
        };
        let (l, r) = (&children[0], &children[1]);
        let replicated = PhysicalLayout::Broadcast;
        if *l == replicated && *r == replicated {
            return Err(VerifyErrorKind::ReplicatedInput { operator: "Join" });
        }
        if *r == replicated && !broadcast_right {
            return Err(VerifyErrorKind::ReplicatedInput {
                operator: "Join right input",
            });
        }
        if *l == replicated && !broadcast_left {
            return Err(VerifyErrorKind::ReplicatedInput {
                operator: "Join left input",
            });
        }
        if (*r == replicated && *l != replicated && broadcast_right)
            || (*l == replicated && *r != replicated && broadcast_left)
            || (*l == PhysicalLayout::Single && *r == PhysicalLayout::Single)
        {
            return Ok(());
        }
        // Integer widths hash equal values alike, and decimal hashes normalize scale.
        let compatible_types = |a: &DataType, b: &DataType| {
            a == b
                || a.is_integer() && b.is_integer()
                || matches!((a, b), (DataType::Decimal(..), DataType::Decimal(..)))
        };
        let compatible = on.iter().all(|(a, b)| {
            a.data_type(&left.schema_ref())
                .ok()
                .zip(b.data_type(&right.schema_ref()).ok())
                .is_some_and(|(a, b)| compatible_types(&a, &b))
        });
        let alignment = JoinAlignment::from_layouts(
            (left, l.clone()),
            (right, r.clone()),
            if compatible { on } else { &[] },
            self.workers,
            true,
            compatible_types,
        );
        for (keys, delivered) in [(alignment.left, l), (alignment.right, r)] {
            if let Some(keys) = keys {
                let part = if keys.is_empty() {
                    Partitioning::Single
                } else {
                    Partitioning::Hash(keys, self.workers)
                };
                return Err(VerifyErrorKind::MissingExchange {
                    operator: "Join",
                    required: part.to_string(),
                    delivered: format!("{delivered:?}"),
                });
            }
        }
        Ok(())
    }

    fn acyclic(&self) -> Result<(), VerifyError> {
        // 0 = unvisited, 1 = on the current path, 2 = done.
        let mut state = vec![0u8; self.definitions.len()];
        for root in 0..self.definitions.len() {
            let mut stack = vec![(root, 0)];
            while let Some((node, next)) = stack.pop() {
                if next == 0 {
                    if state[node] == 2 {
                        continue;
                    }
                    state[node] = 1;
                }
                match self.definitions[node].uses.get(next) {
                    Some(&used) => {
                        stack.push((node, next + 1));
                        match state[used] {
                            1 => {
                                let cycle = &self.definitions[used];
                                return Err(VerifyError {
                                    path: cycle.path.clone(),
                                    kind: VerifyErrorKind::CteCycle { id: cycle.id },
                                });
                            }
                            0 => stack.push((used, 0)),
                            _ => {}
                        }
                    }
                    None => state[node] = 2,
                }
            }
        }
        Ok(())
    }
}

impl PhysicalPlan {
    /// Check expression binding, operator arity, CTE scopes and, when the plan
    /// contains exchanges, the distributed layout each operator needs. The
    /// worker count is taken from the widest hash or round-robin exchange.
    pub fn verify(&self) -> Result<(), VerifyError> {
        let mut distributed = false;
        let mut workers = 2;
        self.visit(&mut |node| {
            let part = match node {
                P::Exchange { partitioning, .. }
                | P::CteRef {
                    partitioning: Some(partitioning),
                    ..
                } => Some(partitioning),
                P::ExchangeSource { .. } | P::OrderedProducer { .. } => None,
                _ => return,
            };
            distributed = true;
            if let Some(Partitioning::Hash(_, n) | Partitioning::RoundRobin(n)) = part {
                workers = workers.max(*n);
            }
        });
        self.verify_for_workers(if distributed { workers } else { 1 })
    }

    /// [`Self::verify`] for a plan built for `workers` workers.
    pub fn verify_for_workers(&self, workers: usize) -> Result<(), VerifyError> {
        self.verify_for_workers_with_order(workers, &[])
    }

    /// [`Self::verify_for_workers`] plus root ordering closure verification against
    /// `required_order` (using `DeliveredProps` derived across operators and CTEs).
    pub fn verify_for_workers_with_order(
        &self,
        workers: usize,
        required_order: &[SortExpr],
    ) -> Result<(), VerifyError> {
        let mut verifier = Verifier {
            workers,
            local: 0,
            scope: HashMap::new(),
            definitions: Vec::new(),
            evaluating: Vec::new(),
            pending_cte_checks: Vec::new(),
        };
        let path = operator_name(self);
        let (layout, delivered) = verifier.node(self, path)?;
        if workers > 1 && layout == PhysicalLayout::Broadcast {
            return Err(VerifyError {
                path: path.to_owned(),
                kind: VerifyErrorKind::ReplicatedInput {
                    operator: "Plan output",
                },
            });
        }
        if !required_order.is_empty() {
            let schema = self.schema_ref();
            let req_keys: Vec<OrderKeyProp> = required_order
                .iter()
                .map(|e| OrderKeyProp::from_sort_expr(e, &schema))
                .collect();
            let order_req = OrderReq::Prefix(req_keys);
            if !order_satisfies(&delivered.order, &order_req, &schema, None) {
                let del_str = if delivered.order.is_empty() {
                    "unordered".to_owned()
                } else {
                    delivered
                        .order
                        .iter()
                        .map(|k| k.format_with_schema(&schema))
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                return Err(VerifyError {
                    path: path.to_owned(),
                    kind: VerifyErrorKind::OrderingUnsatisfied {
                        operator: "Plan output",
                        required: order_req.format_with_schema(&schema),
                        delivered: del_str,
                    },
                });
            }
        }
        verifier.acyclic()
    }
}
