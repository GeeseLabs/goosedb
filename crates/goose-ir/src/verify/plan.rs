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
use crate::verify::Check;
use crate::verify::EnclosingScope;
use crate::verify::PlanVerifyError;
use crate::verify::Verifier;
use crate::verify::VerifyErrorKind;
use crate::verify::label;

fn qualified_scan_schema(spec: &crate::TableScanSpec) -> Schema {
    let mut schema = spec.schema.clone();
    for field in &mut schema.fields {
        if field.qualifier.is_none() {
            field.qualifier = Some(spec.table_name.clone());
        }
    }
    schema
}

impl Verifier<'_> {
    #[stacksafe::stacksafe]
    pub(crate) fn plan(&mut self, plan: &LogicalPlan, edge: String) -> Check {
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
                self.check_schema_ids(&spec.schema)?;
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
                self.same_schema(schema, &Schema::new(derived))?;
                self.check_schema_ids(schema)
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
                self.same_schema(schema, &Schema::new(derived))?;
                self.check_schema_ids(schema)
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
                    Ok(derived) => {
                        self.same_schema(schema, &derived)?;
                        self.check_schema_ids(schema)
                    }
                    Err(e) => self.invalid(e),
                }
            }
            LogicalPlan::WithCtes { .. } => Ok(()),
            LogicalPlan::CteRef { id, schema } => {
                if let Some((_, defined)) = self.ctes.iter().rev().find(|(cte, _)| cte == id) {
                    let defined = defined.clone();
                    self.same_schema(schema, &defined)?;
                    return self.check_schema_ids(schema);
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
                self.check_schema_ids(&merged)?;
                if let Some(cond) = condition {
                    for part in crate::split_conjunction_ref(cond) {
                        self.predicate(part, &merged, "condition".into())?;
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
                        self.same_schema(schema, &Schema::new(fields))?;
                        self.check_schema_ids(schema)
                    }
                    crate::JoinKind::MarkIn(spec) => {
                        let pair = [(spec.left_expr.clone(), spec.right_expr.clone())];
                        self.scoped("in".into(), |v| v.keys(&pair, &ls, &rs))?;
                        let mut fields = ls.fields.into_vec();
                        fields.push(Field::new("mark", DataType::Boolean, true));
                        self.same_schema(schema, &Schema::new(fields))?;
                        self.check_schema_ids(schema)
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
                        self.same_schema(schema, &Schema::new(fields))?;
                        self.check_schema_ids(schema)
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
                self.same_schema(schema, &derived)?;
                self.check_schema_ids(schema)
            }
            LogicalPlan::Values { schema, rows } => {
                self.values(schema, rows)?;
                self.check_schema_ids(schema)
            }
            LogicalPlan::Unnest {
                mode,
                outer_on,
                input,
                exprs,
                fields,
            } => {
                let input = input.schema();
                self.exprs(exprs, &input, "exprs")?;
                let mut output = input.clone();
                output.fields.extend_from_slice(fields);
                if let Some(on) = outer_on {
                    self.predicate(on, &output, "outer_on".into())?;
                }
                match validate_unnest(&input, exprs, fields, outer_on.as_ref(), *mode) {
                    Ok(()) => self.check_schema_ids(&output),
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

    /// Every field in a node schema must have a bound, node-unique [`crate::ColumnId`].
    pub(crate) fn check_schema_ids(&self, schema: &Schema) -> Check {
        let mut seen = HashSet::with_capacity(schema.len());
        for (index, field) in schema.fields.iter().enumerate() {
            let id = field.column_id();
            if !id.is_bound() {
                return self.fail(VerifyErrorKind::UnboundSchemaColumn {
                    index,
                    name: field.name.clone(),
                });
            }
            if !seen.insert(id) {
                return self.fail(VerifyErrorKind::DuplicateSchemaColumnId {
                    index,
                    name: field.name.clone(),
                    id,
                });
            }
        }
        Ok(())
    }

    /// Widths, types and nullability must agree. A stored field may be nullable where the
    /// derivation proves it is not, but never the reverse.
    pub(crate) fn same_schema(&self, stored: &Schema, derived: &Schema) -> Check {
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
}
