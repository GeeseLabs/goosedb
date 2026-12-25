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

use std::collections::BTreeMap;
use std::collections::HashSet;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::next_column_id;

use super::ResolvedTableSource;
use super::SchemaProvider;
use super::SqlBinder;
use super::TableFunctionSpec;
use super::declared_name;
use super::expr::SelectAliases;
use super::expr::object_name_str;
use super::query::reject_unnest;
use super::sample;
use super::scope::BindScope;
use super::scope::ScopeCol;
use super::scope::fold_unquoted_parts;
use super::scope::ident_parts;
use super::scope::relation_candidates;
use crate::error::SqlError;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::TableFactor;
use crate::syntax::ast::Value;
use crate::syntax::ast::{self};

impl SqlBinder<'_> {
    fn bind_range_table_function(
        &self,
        kind: &str,
        args: &[ast::FunctionArg],
    ) -> exn::Result<TableFunctionSpec, SqlError> {
        if args.is_empty() || args.len() > 3 {
            exn::bail!(SqlError::invalid_sql(format!(
                "{kind}() requires one to three arguments"
            )));
        }
        let args = args
            .iter()
            .map(|arg| match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => Ok(expr),
                _ => Err(SqlError::invalid_sql(format!(
                    "{kind}() requires positional scalar arguments"
                ))),
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let scope = BindScope::default();
        let registry = goose_function::FuncRegistry::get();
        let scalar = |expr| -> exn::Result<ScalarValue, SqlError> {
            let bound = self.bind_expr(expr, &scope)?;
            registry.eval_constant_expr(&bound).ok_or_else(|| {
                SqlError::invalid_sql(format!("{kind}() requires constant arguments")).into()
            })
        };
        let (left, right) = if args.len() == 1 {
            (None, scalar(args[0])?)
        } else {
            (Some(scalar(args[0])?), scalar(args[1])?)
        };
        let is_timestamp = |value: &ScalarValue| {
            matches!(
                value,
                ScalarValue::TimestampMicros(_) | ScalarValue::Date32(_)
            )
        };
        let temporal = is_timestamp(&right) || left.as_ref().is_some_and(is_timestamp);
        let ty = if temporal {
            DataType::TimestampMicros
        } else {
            DataType::Int64
        };
        let endpoint = |value: ScalarValue| -> exn::Result<i64, SqlError> {
            if (temporal && !is_timestamp(&value))
                || (!temporal && !matches!(value, ScalarValue::Int32(_) | ScalarValue::Int64(_)))
            {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{kind}() requires matching integer or timestamp bounds"
                )));
            }
            match value.cast_to(&ty).map_err(SqlError::from)? {
                ScalarValue::Int64(n) | ScalarValue::TimestampMicros(n) => Ok(n),
                _ => unreachable!("checked range endpoint type"),
            }
        };
        let start = left.map(endpoint).transpose()?.unwrap_or(0);
        let stop = endpoint(right)?;
        let (step, unit) = if temporal {
            let interval = match args.get(2).map(|expr| &expr.kind) {
                None => None,
                Some(ExprKind::Interval(interval)) => Some((interval, false)),
                Some(ExprKind::UnaryOp {
                    op: ast::UnaryOperator::Minus,
                    expr,
                }) if matches!(&expr.kind, ExprKind::Interval(_)) => {
                    let ExprKind::Interval(interval) = &expr.kind else {
                        unreachable!()
                    };
                    Some((interval, true))
                }
                Some(_) => exn::bail!(SqlError::invalid_sql(
                    "Timestamp range step must be an INTERVAL"
                )),
            };
            if let Some((interval, negative)) = interval {
                let (unit, quantity) = self
                    .lower_interval(interval, &scope, &SelectAliases::new())?
                    .into_parts()?;
                if goose_ir::types::TemporalUnit::parse(&unit).is_none() {
                    exn::bail!(SqlError::invalid_sql("Unsupported range interval unit"));
                }
                let quantity = goose_function::type_check(quantity, &Schema::empty())
                    .map_err(SqlError::from_function)?;
                let Some(ScalarValue::Int64(mut step)) = registry.eval_constant_expr(&quantity)
                else {
                    exn::bail!(SqlError::invalid_sql(
                        "Range interval requires a constant integer quantity"
                    ));
                };
                if negative {
                    step = step.checked_neg().ok_or_else(|| {
                        SqlError::invalid_sql("Range interval quantity overflows BIGINT")
                    })?;
                }
                (step, Some(unit.to_ascii_lowercase()))
            } else {
                (1, Some("day".into()))
            }
        } else {
            (
                args.get(2)
                    .map(|expr| scalar(expr).and_then(endpoint))
                    .transpose()?
                    .unwrap_or(1),
                None,
            )
        };
        if step == 0 {
            exn::bail!(SqlError::invalid_sql("Range step must be nonzero"));
        }
        Ok(TableFunctionSpec::Range {
            inclusive: kind == "generate_series",
            start,
            stop,
            step,
            unit,
        })
    }

    pub(super) fn unnest_field(&mut self, input: &Schema) -> Field {
        loop {
            let name = self.next_unique_col("unnest");
            if input.index_of(&name).is_none() {
                return Field::new(name, DataType::Variant, true).with_id(next_column_id());
            }
        }
    }

    pub(super) fn bind_table_unnest(
        &mut self,
        plan: LogicalPlan,
        scope: BindScope,
        factor: &TableFactor,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        self.bind_unnest_join(plan, scope, factor, false, None)
    }

    pub(super) fn bind_unnest_join(
        &mut self,
        plan: LogicalPlan,
        mut scope: BindScope,
        factor: &TableFactor,
        outer: bool,
        on: Option<&SqlExpr>,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let (array_exprs, alias, with_ordinality) = match factor {
            TableFactor::Unnest {
                array_exprs,
                alias,
                with_ordinality,
            } => (
                array_exprs.iter().collect::<Vec<_>>(),
                alias,
                with_ordinality,
            ),
            _ => exn::bail!(SqlError::internal("Expected UNNEST table factor")),
        };
        let columns = alias.as_ref().map_or(&[][..], |a| a.columns.as_slice());
        let outputs = array_exprs.len() + usize::from(*with_ordinality);
        validate_column_aliases(columns, outputs)?;
        let qualifier = alias
            .as_ref()
            .map_or_else(|| "unnest".into(), |a| declared_name(&a.name));
        let schema = plan.schema();
        let mut exprs = Vec::with_capacity(array_exprs.len());
        let mut fields = Vec::with_capacity(array_exprs.len());
        for expr in array_exprs {
            let expr = self.bind_expr(expr, &scope)?;
            reject_unnest(&expr, "UNNEST arguments")?;
            if self.contains_aggregate(&expr)
                || self.contains_window(&expr)
                || self.contains_grouping(&expr)
            {
                exn::bail!(SqlError::invalid_sql(
                    "UNNEST arguments cannot use aggregate, window or grouping functions"
                ));
            }
            exprs.push(expr);
        }
        for i in 0..outputs {
            let ordinal = i == exprs.len();
            let mut f = self.unnest_field(&schema);
            if ordinal {
                f.data_type = DataType::Int64;
                f.nullable = outer;
            }
            let name = columns
                .get(i)
                .map(|c| declared_name(&c.name))
                .unwrap_or_else(|| {
                    if ordinal {
                        "ordinality".into()
                    } else if exprs.len() == 1 {
                        "unnest".into()
                    } else {
                        format!("unnest{}", i + 1)
                    }
                });
            scope.cols.push(ScopeCol {
                id: f.column_id(),
                qualified_only: false,
                hidden: false,
                qualifier_parts: vec![qualifier.clone()],
                qualifier_suffixes: false,
                orig_name: name,
                ir_name: f.name.clone(),
                data_type: f.data_type.clone(),
                nullable: f.nullable,
            });
            fields.push(f);
        }
        let predicate = on.map(|on| self.bind_expr(on, &scope)).transpose()?;
        if let Some(on) = &predicate {
            reject_unnest(on, "JOIN ON")?;
            if !matches!(on.get_type(), DataType::Boolean | DataType::Null)
                || self.contains_window(on)
                || self.contains_grouping(on)
                || self.contains_aggregate(on)
            {
                exn::bail!(SqlError::invalid_sql(
                    "UNNEST join condition requires a scalar boolean"
                ));
            }
        }
        let mut filter = predicate;
        let outer_on = outer.then(|| {
            filter
                .take()
                .unwrap_or(goose_ir::Expr::Literal(ScalarValue::Boolean(true)))
        });
        goose_ir::plan::validate_unnest(
            &schema,
            &exprs,
            &fields,
            outer_on.as_ref(),
            goose_ir::UnnestMode::Unnest,
        )
        .map_err(SqlError::from)?;
        let plan = LogicalPlan::Unnest {
            mode: goose_ir::UnnestMode::Unnest,
            input: Box::new(plan),
            exprs,
            fields,
            outer_on,
        };
        let plan = if let Some(predicate) = filter {
            LogicalPlan::Filter {
                input: Box::new(plan),
                predicate,
            }
        } else {
            plan
        };
        Ok((plan, scope))
    }

    #[inline(never)]
    pub(super) fn bind_table_flatten(
        &mut self,
        plan: LogicalPlan,
        scope: BindScope,
        factor: &TableFactor,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        self.bind_flatten_join(plan, scope, factor, false, None)
    }

    #[inline(never)]
    pub(super) fn bind_flatten_join(
        &mut self,
        plan: LogicalPlan,
        mut scope: BindScope,
        factor: &TableFactor,
        outer: bool,
        on: Option<&SqlExpr>,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let (raw_args, alias) = match factor {
            TableFactor::Flatten { args, alias, .. } => (args.as_slice(), alias),
            _ => exn::bail!(SqlError::internal("Expected FLATTEN table factor")),
        };
        if !(1..=2).contains(&raw_args.len()) {
            exn::bail!(SqlError::invalid_sql(
                "FLATTEN expects 1 or 2 arguments: FLATTEN(value[, path])"
            ));
        }
        let columns = alias.as_ref().map_or(&[][..], |a| a.columns.as_slice());
        validate_column_aliases(columns, 3)?;
        let qualifier = alias
            .as_ref()
            .map_or_else(|| "flatten".into(), |a| declared_name(&a.name));
        let schema = plan.schema();

        let bind_arg = |this: &mut Self, raw: &SqlExpr| -> exn::Result<goose_ir::Expr, SqlError> {
            let expr = this.bind_expr(raw, &scope)?;
            reject_unnest(&expr, "FLATTEN arguments")?;
            if this.contains_aggregate(&expr)
                || this.contains_window(&expr)
                || this.contains_grouping(&expr)
            {
                exn::bail!(SqlError::invalid_sql(
                    "FLATTEN arguments cannot use aggregate, window or grouping functions"
                ));
            }
            Ok(expr)
        };

        let input_expr = bind_arg(self, &raw_args[0])?;
        if !matches!(input_expr.get_type(), DataType::Variant | DataType::Null) {
            exn::bail!(SqlError::type_mismatch(format!(
                "FLATTEN expects a VARIANT input, got {}",
                input_expr.get_type()
            )));
        }

        let target_expr = if let Some(raw_path) = raw_args.get(1) {
            let path_expr = bind_arg(self, raw_path)?;
            if !matches!(path_expr.get_type(), DataType::Utf8 | DataType::Null) {
                exn::bail!(SqlError::type_mismatch(format!(
                    "FLATTEN path must be VARCHAR, got {}",
                    path_expr.get_type()
                )));
            }
            if let Some(ScalarValue::Utf8(raw)) =
                goose_function::FuncRegistry::get().eval_constant_expr(&path_expr)
            {
                goose_ir::variant::VariantPath::parse(&raw).map_err(SqlError::from)?;
            }
            goose_ir::scalar_fn(
                goose_ir::ScalarFunc::VariantGet,
                vec![input_expr, path_expr],
            )
        } else {
            input_expr
        };

        let mut fields = Vec::with_capacity(3);
        for (i, (default_name, data_type)) in [
            ("key", DataType::Utf8),
            ("index", DataType::Int64),
            ("value", DataType::Variant),
        ]
        .into_iter()
        .enumerate()
        {
            let ir_name = loop {
                let candidate = self.next_unique_col(default_name);
                if schema.index_of(&candidate).is_none()
                    && fields.iter().all(|f: &Field| f.name != candidate)
                {
                    break candidate;
                }
            };
            let f = Field::new(ir_name.clone(), data_type, true).with_id(next_column_id());
            let orig_name = columns
                .get(i)
                .map(|c| declared_name(&c.name))
                .unwrap_or_else(|| default_name.into());
            scope.cols.push(ScopeCol {
                id: f.column_id(),
                qualified_only: false,
                hidden: false,
                qualifier_parts: vec![qualifier.clone()],
                qualifier_suffixes: false,
                orig_name,
                ir_name,
                data_type: f.data_type.clone(),
                nullable: f.nullable,
            });
            fields.push(f);
        }

        let predicate = on.map(|on| self.bind_expr(on, &scope)).transpose()?;
        if let Some(on) = &predicate {
            reject_unnest(on, "JOIN ON")?;
            if !matches!(on.get_type(), DataType::Boolean | DataType::Null)
                || self.contains_window(on)
                || self.contains_grouping(on)
                || self.contains_aggregate(on)
            {
                exn::bail!(SqlError::invalid_sql(
                    "FLATTEN join condition requires a scalar boolean"
                ));
            }
        }
        let mut filter = predicate;
        let outer_on = outer.then(|| {
            filter
                .take()
                .unwrap_or(goose_ir::Expr::Literal(ScalarValue::Boolean(true)))
        });
        let exprs = vec![target_expr];
        goose_ir::plan::validate_unnest(
            &schema,
            &exprs,
            &fields,
            outer_on.as_ref(),
            goose_ir::UnnestMode::Flatten,
        )
        .map_err(SqlError::from)?;
        let plan = LogicalPlan::Unnest {
            mode: goose_ir::UnnestMode::Flatten,
            input: Box::new(plan),
            exprs,
            fields,
            outer_on,
        };
        let plan = if let Some(predicate) = filter {
            LogicalPlan::Filter {
                input: Box::new(plan),
                predicate,
            }
        } else {
            plan
        };
        Ok((plan, scope))
    }

    fn bind_resolved_source_scan(
        &self,
        resolved: ResolvedTableSource,
        alias: Option<&ast::TableAlias>,
        qualifier: String,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        Self::bind_scan(
            resolved.table_name,
            resolved.scan_schema,
            resolved.schema.len(),
            alias,
            qualifier,
        )
    }

    fn bind_scan(
        name: String,
        schema: Schema,
        visible_len: usize,
        alias: Option<&ast::TableAlias>,
        qualifier: String,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let schema = schema.with_global_ids();
        let aliases = alias.map_or(&[][..], |a| a.columns.as_slice());
        validate_column_aliases(aliases, visible_len)?;
        let scan = LogicalPlan::TableScan(TableScanSpec::new(name, schema));
        let scan = rename_table_columns(scan, aliases)?;
        let (plan, qualifier) = if let Some(alias) = alias {
            let name = declared_name(&alias.name);
            (apply_relation_alias(scan, &name), name)
        } else {
            (scan, qualifier)
        };
        let schema = plan.schema();
        Ok((
            plan,
            BindScope::from_scan_schema(Some(qualifier), &schema, visible_len),
        ))
    }

    fn bind_source_scan(
        &self,
        name: String,
        visible_len: usize,
        alias: Option<&ast::TableAlias>,
        qualifier: String,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let schema = self
            .provider
            .table_scan_schema_checked(&name)?
            .ok_or_else(|| SqlError::table_not_found(self.provider.missing_table_message(&name)))?;
        Self::bind_scan(name, schema, visible_len, alias, qualifier)
    }

    fn table_sample(
        &mut self,
        input: LogicalPlan,
        sample: &ast::TableSample,
    ) -> exn::Result<LogicalPlan, SqlError> {
        use goose_ir::BinaryOp;
        use goose_ir::ScalarFunc;
        use goose_ir::SortExpr;
        use goose_ir::WindowExpr;
        use goose_ir::WindowFunc;
        use goose_ir::binary;
        use goose_ir::lit;
        use goose_ir::scalar_fn;
        let block = match sample.name {
            Some(ast::TableSampleMethod::System) => 32_i64,
            _ => 1,
        };
        let seed = sample
            .seed
            .as_ref()
            .map(|seed| match &seed.value {
                Value::Number(s) => s
                    .parse::<u64>()
                    .map(|v| v as i64)
                    .map_err(|_| SqlError::invalid_sql("Sample seed must be an integer")),
                _ => Err(SqlError::invalid_sql("Sample seed must be an integer")),
            })
            .transpose()?
            .unwrap_or_else(|| {
                let id = self.alias_counter.get();
                self.alias_counter.set(id + 1);
                id as i64
            });
        let quantity = &sample.quantity;
        let ExprKind::Value(literal) = &quantity.value.kind else {
            exn::bail!(SqlError::invalid_sql(
                "Sample size must be a nonnegative number"
            ));
        };
        let Value::Number(value) = &literal.value else {
            exn::bail!(SqlError::invalid_sql("Sample size must be a number"));
        };
        let (limit, threshold) = if matches!(quantity.unit, Some(ast::TableSampleUnit::Rows)) {
            (
                Some(value.parse::<usize>().map_err(|_| {
                    SqlError::invalid_sql("Sample row count must be a nonnegative integer")
                })?),
                None,
            )
        } else {
            let pct = value
                .parse::<f64>()
                .map_err(|_| SqlError::invalid_sql("Invalid sample percentage"))?;
            if !(0.0..=100.0).contains(&pct) {
                exn::bail!(SqlError::invalid_sql(
                    "Sample percentage must be between 0 and 100"
                ));
            }
            if pct == 100.0 {
                return Ok(input);
            }
            let cut = ((pct / 100.0 * (u64::MAX as f64)) as u64 ^ (1_u64 << 63)) as i64;
            (None, Some(cut))
        };
        if limit == Some(0) || threshold == Some(i64::MIN) {
            return Ok(LogicalPlan::Limit {
                input: Box::new(input),
                skip: 0,
                fetch: Some(0),
            });
        }
        let original = input.schema();
        let visible: Vec<_> = original.fields.iter().map(col_ref).collect();
        let ordinal = loop {
            let name = self.next_unique_col("sample_ordinal");
            if original.index_of(&name).is_none() {
                break Field::new(name, DataType::Int64, false).with_id(next_column_id());
            }
        };
        // The execution pipeline numbers physical input rows without sorting or
        // reading payload columns that the outer query did not request.
        let mut schema = original.clone();
        schema.fields.push(ordinal.clone());
        let window = WindowExpr {
            func: WindowFunc::RowNumber,
            args: Vec::new(),
            partition_by: Vec::new(),
            order_by: Vec::new(),
            filter: None,
            frame: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        };
        let numbered = LogicalPlan::Window {
            input: Box::new(input),
            window_exprs: vec![window],
            partition_limit: None,
            schema,
        };
        let rank = scalar_fn(
            ScalarFunc::SamplePriority,
            vec![col_ref(&ordinal), lit(block), lit(seed)],
        );
        let sampled = if let Some(fetch) = limit {
            let mut keys = vec![SortExpr::new(rank, true, false)];
            if block > 1 {
                keys.push(SortExpr::new(
                    scalar_fn(
                        ScalarFunc::SamplePriority,
                        vec![col_ref(&ordinal), lit(1i64), lit(seed)],
                    ),
                    true,
                    false,
                ));
            }
            keys.push(SortExpr::new(col_ref(&ordinal), true, false));
            LogicalPlan::Limit {
                input: Box::new(LogicalPlan::Sort {
                    input: Box::new(numbered),
                    exprs: keys,
                }),
                skip: 0,
                fetch: Some(fetch),
            }
        } else {
            LogicalPlan::Filter {
                input: Box::new(numbered),
                predicate: binary(
                    rank,
                    BinaryOp::Lt,
                    lit(threshold.expect("percentage cutoff")),
                ),
            }
        };
        Ok(LogicalPlan::Project {
            input: Box::new(sampled),
            exprs: visible,
            schema: original,
        })
    }

    fn bind_table_version(
        &self,
        version: &ast::TableVersion,
    ) -> exn::Result<(Option<i64>, Option<i64>), SqlError> {
        let scope = BindScope::default();
        let registry = goose_function::FuncRegistry::get();
        let span = version.expr().span;
        let bound = self.bind_expr(version.expr(), &scope)?;
        match version {
            ast::TableVersion::Version(_) => {
                let value = registry.eval_constant_expr(&bound).ok_or_else(|| {
                    SqlError::invalid_sql(
                        "VERSION AS OF requires a constant non-negative integer snapshot ID",
                    )
                    .with_span(span)
                })?;
                let id = match value {
                    ScalarValue::Int8(n) => i64::from(n),
                    ScalarValue::Int16(n) => i64::from(n),
                    ScalarValue::Int32(n) => i64::from(n),
                    ScalarValue::Int64(n) => n,
                    ScalarValue::UInt8(n) => i64::from(n),
                    ScalarValue::UInt16(n) => i64::from(n),
                    ScalarValue::UInt32(n) => i64::from(n),
                    ScalarValue::UInt64(n) => i64::try_from(n).map_err(|_| {
                        SqlError::invalid_sql("Iceberg snapshot ID overflows BIGINT")
                            .with_span(span)
                    })?,
                    _ => {
                        exn::bail!(
                            SqlError::invalid_sql(
                                "VERSION AS OF requires a constant non-negative integer snapshot ID"
                            )
                            .with_span(span)
                        );
                    }
                };
                if id < 0 {
                    exn::bail!(
                        SqlError::invalid_sql(format!(
                            "Invalid Iceberg snapshot ID {id}: must be non-negative"
                        ))
                        .with_span(span)
                    );
                }
                Ok((Some(id), None))
            }
            ast::TableVersion::Timestamp(_) => {
                let value = registry.eval_constant_expr(&bound).ok_or_else(|| {
                    SqlError::invalid_sql(
                        "TIMESTAMP AS OF requires a constant TIMESTAMP, DATE, or ISO-8601 timestamp string",
                    )
                    .with_span(span)
                })?;
                let timestamp_ms = match value {
                    ScalarValue::TimestampMicros(us) => us.div_euclid(1_000),
                    ScalarValue::Date32(days) => {
                        i64::from(days).checked_mul(86_400_000).ok_or_else(|| {
                            SqlError::overflow("TIMESTAMP AS OF date exceeds range").with_span(span)
                        })?
                    }
                    ScalarValue::Utf8(raw) => {
                        let us = goose_function::temporal::parse_timestamp_literal(&raw)
                            .ok_or_else(|| {
                                SqlError::invalid_sql(format!(
                                    "Invalid TIMESTAMP AS OF literal '{raw}'"
                                ))
                                .with_span(span)
                            })?;
                        us.div_euclid(1_000)
                    }
                    _ => {
                        exn::bail!(
                            SqlError::invalid_sql(
                                "TIMESTAMP AS OF requires a constant TIMESTAMP, DATE, or ISO-8601 timestamp string"
                            )
                            .with_span(span)
                        );
                    }
                };
                Ok((None, Some(timestamp_ms)))
            }
        }
    }

    #[stacksafe::stacksafe]
    pub(super) fn bind_table_factor(
        &mut self,
        factor: &TableFactor,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        self.bind_table_factor_inner(factor)
            .map_err(|err| match factor {
                TableFactor::Table { name, .. } => {
                    SqlError::at_span(err, name.0.last().and_then(|id| id.span))
                }
                _ => err,
            })
    }

    fn bind_table_factor_inner(
        &mut self,
        factor: &TableFactor,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let insert_csv_hint = self.insert_csv_hint.take();
        if matches!(
            factor,
            TableFactor::Table {
                sample: Some(_),
                ..
            } | TableFactor::Derived {
                sample: Some(_),
                ..
            }
        ) {
            let mut input = factor.clone();
            let sample = match &mut input {
                TableFactor::Table { sample, .. } | TableFactor::Derived { sample, .. } => {
                    sample.take().expect("sampled relation")
                }
                _ => unreachable!(),
            };
            let (plan, scope) = self.bind_table_factor(&input)?;
            return Ok((self.table_sample(plan, &sample)?, scope));
        }
        if let TableFactor::Table {
            name,
            args,
            alias,
            sample: None,
            version: Some(version),
        } = factor
        {
            self.provider.validate_source_read()?;
            let (snapshot_id, timestamp_ms) = self.bind_table_version(version)?;
            if let Some(table_args) = args {
                let func_name = object_name_str(name).to_ascii_lowercase();
                if !matches!(func_name.as_str(), "read_iceberg" | "iceberg_scan") {
                    exn::bail!(
                        SqlError::invalid_sql(
                            "VERSION AS OF / TIMESTAMP AS OF requires an Iceberg table"
                        )
                        .with_span(version.expr().span)
                    );
                }
                let mut spec =
                    bind_file_table_function(self.provider, &func_name, &table_args.args)?;
                if let TableFunctionSpec::File {
                    snapshot_id: existing_snap,
                    timestamp_ms: existing_ts,
                    ..
                } = &mut spec
                {
                    if existing_snap.is_some() || existing_ts.is_some() {
                        exn::bail!(
                            SqlError::invalid_sql("Duplicate Iceberg time-travel specification")
                                .with_span(version.expr().span)
                        );
                    }
                    *existing_snap = snapshot_id;
                    *existing_ts = timestamp_ms;
                }
                let resolved = self
                    .provider
                    .resolve_table_function(&spec)?
                    .ok_or_else(|| {
                        SqlError::table_not_found(format!(
                            "Table function '{func_name}' could not resolve source"
                        ))
                    })?;
                return self.bind_resolved_source_scan(resolved, alias.as_ref(), func_name);
            }
            if let [part] = name.0.as_slice()
                && part.quote_style == Some('\'')
            {
                let spec = TableFunctionSpec::File {
                    format: "iceberg".to_owned(),
                    location: part.value.clone(),
                    snapshot_id,
                    timestamp_ms,
                    options: Vec::new(),
                };
                let resolved = self
                    .provider
                    .resolve_table_function(&spec)?
                    .ok_or_else(|| {
                        SqlError::table_not_found(format!(
                            "Iceberg table '{}' could not be resolved",
                            part.value
                        ))
                    })?;
                return self.bind_resolved_source_scan(
                    resolved,
                    alias.as_ref(),
                    part.value.clone(),
                );
            }
            if let [part] = ident_parts(name).as_slice()
                && self.resolve_cte(*part)?.is_some()
            {
                exn::bail!(
                    SqlError::invalid_sql(
                        "VERSION AS OF / TIMESTAMP AS OF requires an Iceberg table"
                    )
                    .with_span(version.expr().span)
                );
            }
            let table = self.resolve_table_reference(name)?;
            if name.0.len() >= 2
                && self.provider.table_schema_checked(&table)?.is_none()
                && let Some(last) = name.0.last()
                && matches!(
                    declared_name(last).as_str(),
                    "snapshots" | "history" | "files" | "manifests" | "partitions"
                )
            {
                let parent_name = ast::ObjectName(name.0[..name.0.len() - 1].to_vec());
                let parent_raw = object_name_str(&parent_name);
                let parent_lower = fold_unquoted_parts(&parent_name);
                for candidate in relation_candidates(&parent_raw, &parent_lower) {
                    if self.provider.table_schema_checked(candidate)?.is_some() {
                        exn::bail!(
                            SqlError::invalid_sql(
                                "Time travel (VERSION AS OF / TIMESTAMP AS OF) is not supported on Iceberg metadata tables"
                            )
                            .with_span(version.expr().span)
                        );
                    }
                }
            }
            let spec = TableFunctionSpec::IcebergSnapshot {
                table: table.clone(),
                snapshot_id,
                timestamp_ms,
            };
            let resolved = self
                .provider
                .resolve_table_function(&spec)?
                .ok_or_else(|| {
                    SqlError::table_not_found(self.provider.missing_table_message(&table))
                })?;
            return self.bind_resolved_source_scan(
                resolved,
                alias.as_ref(),
                name.0.last().map(declared_name).unwrap_or(table),
            );
        }
        match factor {
            factor if super::join::is_unnest(factor) => {
                self.bind_table_unnest(LogicalPlan::one_row(), BindScope::default(), factor)
            }
            factor if super::join::is_flatten(factor) => {
                self.bind_table_flatten(LogicalPlan::one_row(), BindScope::default(), factor)
            }
            TableFactor::Table {
                name,
                alias,
                args: Some(table_args),
                sample: None,
                ..
            } => {
                self.provider.validate_source_read()?;
                let func_name = object_name_str(name).to_ascii_lowercase();
                let is_range = matches!(func_name.as_str(), "range" | "generate_series");
                let is_sample = sample::is_sample_table_function(&func_name);
                let mut spec = if is_range || is_sample {
                    if !matches!(ident_parts(name).as_slice(), [part] if !part.quoted) {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Unsupported table function '{name}'"
                        )));
                    }
                    if is_range {
                        self.bind_range_table_function(&func_name, &table_args.args)?
                    } else {
                        sample::bind_sample_table_function(&func_name, &table_args.args)?
                    }
                } else {
                    bind_file_table_function(self.provider, &func_name, &table_args.args)?
                };
                if let Some(hint) = insert_csv_hint {
                    apply_insert_csv_hint(&mut spec, &hint);
                }
                let resolved = self
                    .provider
                    .resolve_table_function(&spec)?
                    .ok_or_else(|| {
                        SqlError::table_not_found(format!(
                            "Table function '{func_name}' could not resolve source"
                        ))
                    })?;
                self.bind_resolved_source_scan(resolved, alias.as_ref(), func_name)
            }
            TableFactor::Table {
                name,
                alias,
                args: None,
                sample: None,
                ..
            } => {
                let raw_name = object_name_str(name);
                if matches!(name.0.as_slice(), [part] if part.quote_style == Some('\'')) {
                    self.provider.validate_source_read()?;
                    let location = crate::syntax::quoted_location(&raw_name)?;
                    if let Some(hint) = insert_csv_hint
                        && let Some(kind) = super::etl::infer_copy_from_format(&location)
                        && matches!(kind.as_str(), "csv" | "tsv")
                    {
                        let mut spec = TableFunctionSpec::File {
                            format: kind,
                            location: location.clone(),
                            snapshot_id: None,
                            timestamp_ms: None,
                            options: Vec::new(),
                        };
                        apply_insert_csv_hint(&mut spec, &hint);
                        if let Some(resolved) = self.provider.resolve_table_function(&spec)? {
                            return self.bind_resolved_source_scan(
                                resolved,
                                alias.as_ref(),
                                raw_name,
                            );
                        }
                    }
                    let schema =
                        self.provider
                            .table_schema_checked(&location)?
                            .ok_or_else(|| {
                                SqlError::table_not_found(format!("Table '{raw_name}' not found"))
                            })?;
                    return self.bind_source_scan(location, schema.len(), alias.as_ref(), raw_name);
                }
                let parts = ident_parts(name);
                let lower = fold_unquoted_parts(name);
                let alias_str = alias.as_ref().map(|a| declared_name(&a.name));

                let cte = if let [part] = parts.as_slice() {
                    self.resolve_cte(*part)?
                } else {
                    None
                };
                if let Some((cte_name, cte_id, cte_schema)) = cte {
                    let cte_ref = LogicalPlan::CteRef {
                        id: cte_id,
                        schema: cte_schema.with_global_ids(),
                    };
                    let cte_plan = rename_table_columns(
                        cte_ref,
                        alias.as_ref().map_or(&[][..], |a| a.columns.as_slice()),
                    )?;
                    let qual = alias_str.clone().or(Some(cte_name));
                    let plan = if let Some(al) = alias_str {
                        apply_relation_alias(cte_plan, &al)
                    } else {
                        cte_plan
                    };
                    let schema = plan.schema();
                    return Ok((plan, BindScope::from_schema(qual, &schema)));
                }

                self.provider.validate_source_read()?;
                let mut resolved = None;
                for candidate in relation_candidates(&raw_name, &lower) {
                    if let Some(schema) = self.provider.table_schema_checked(candidate)? {
                        resolved = Some((candidate.to_owned(), schema));
                        break;
                    }
                }
                let Some((resolved_name, schema)) = resolved else {
                    if name.0.len() >= 2
                        && let Some(last) = name.0.last()
                    {
                        let suffix = declared_name(last);
                        if matches!(
                            suffix.as_str(),
                            "snapshots" | "history" | "files" | "manifests" | "partitions"
                        ) {
                            let parent_name = ast::ObjectName(name.0[..name.0.len() - 1].to_vec());
                            let parent_parts = ident_parts(&parent_name);
                            if let [part] = parent_parts.as_slice()
                                && self.resolve_cte(*part)?.is_some()
                            {
                                exn::bail!(SqlError::invalid_sql(format!(
                                    "Iceberg metadata table '{suffix}' requires a named Iceberg table"
                                )));
                            }
                            let parent_raw = object_name_str(&parent_name);
                            let parent_lower = fold_unquoted_parts(&parent_name);
                            let mut parent_table = None;
                            for candidate in relation_candidates(&parent_raw, &parent_lower) {
                                if self.provider.table_schema_checked(candidate)?.is_some() {
                                    parent_table = Some(candidate.to_owned());
                                    break;
                                }
                            }
                            if let Some(table) = parent_table {
                                let spec = TableFunctionSpec::IcebergMetadata {
                                    table: table.clone(),
                                    metadata_table: suffix.clone(),
                                };
                                let resolved = self
                                    .provider
                                    .resolve_table_function(&spec)?
                                    .ok_or_else(|| {
                                        SqlError::table_not_found(
                                            self.provider.missing_table_message(&table),
                                        )
                                    })?;
                                return self.bind_resolved_source_scan(
                                    resolved,
                                    alias.as_ref(),
                                    suffix,
                                );
                            }
                        }
                    }
                    let missing = || {
                        let path_literal = name.0.iter().any(|part| part.quote_style == Some('\''));
                        SqlError::table_not_found(if path_literal {
                            format!("Table '{raw_name}' not found")
                        } else {
                            self.provider.missing_table_message(&raw_name)
                        })
                    };
                    let dataset = self
                        .sample_fallback_dataset
                        .as_deref()
                        .filter(|_| parts.len() == 1)
                        .ok_or_else(missing)?;
                    let resolved = self
                        .provider
                        .resolve_sample_fallback_table(dataset, &lower)?
                        .ok_or_else(missing)?;
                    return self.bind_resolved_source_scan(resolved, alias.as_ref(), lower);
                };
                let folded = resolved_name != raw_name;
                if folded {
                    self.folded_relation.set(true);
                }
                let (plan, mut scope) = self.bind_source_scan(
                    resolved_name.clone(),
                    schema.len(),
                    alias.as_ref(),
                    resolved_name,
                )?;
                if alias.is_none() && parts.len() > 1 {
                    let qualifiers = parts
                        .iter()
                        .map(|part| {
                            if folded && !part.quoted {
                                part.value.to_ascii_lowercase()
                            } else {
                                part.value.to_owned()
                            }
                        })
                        .collect::<Vec<_>>();
                    for col in &mut scope.cols {
                        col.qualifier_parts.clone_from(&qualifiers);
                        col.qualifier_suffixes = true;
                    }
                }
                Ok((plan, scope))
            }
            TableFactor::Derived {
                subquery,
                alias,
                sample: None,
                ..
            } => {
                let sub_plan = rename_table_columns(
                    self.bind_query(subquery)?,
                    alias.as_ref().map_or(&[][..], |a| a.columns.as_slice()),
                )?;
                let alias_str = alias.as_ref().map(|a| declared_name(&a.name));
                let plan = if let Some(al) = &alias_str {
                    apply_relation_alias(sub_plan, al)
                } else {
                    sub_plan
                };
                let schema = plan.schema();
                Ok((plan, BindScope::from_schema(alias_str, &schema)))
            }
            TableFactor::Pivot { table, alias, .. } | TableFactor::Unpivot { table, alias, .. } => {
                let (plan, scope) = self.bind_table_factor(table)?;
                let plan = if matches!(factor, TableFactor::Pivot { .. }) {
                    self.bind_native_pivot(plan, &scope, factor)?
                } else {
                    self.bind_native_unpivot(plan, &scope, factor)?
                };
                let plan = rename_table_columns(
                    plan,
                    alias.as_ref().map_or(&[], |a| a.columns.as_slice()),
                )?;
                let qualifier = alias.as_ref().map(|a| declared_name(&a.name));
                let plan = if let Some(alias) = &qualifier {
                    apply_relation_alias(plan, alias)
                } else {
                    plan
                };
                let schema = plan.schema();
                Ok((plan, BindScope::from_schema(qualifier, &schema)))
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => self.bind_table_with_joins(table_with_joins),
            _ => Err(exn::Exn::new(SqlError::invalid_sql(
                "Unsupported FROM table factor",
            ))),
        }
    }
}

fn apply_relation_alias(mut plan: LogicalPlan, alias: &str) -> LogicalPlan {
    match &mut plan {
        LogicalPlan::TableScan(spec) => {
            spec.schema = spec.schema.with_qualifier(alias);
        }
        LogicalPlan::CteRef { schema, .. }
        | LogicalPlan::Project { schema, .. }
        | LogicalPlan::Aggregate { schema, .. }
        | LogicalPlan::Join { schema, .. }
        | LogicalPlan::Union { schema, .. }
        | LogicalPlan::Values { schema, .. }
        | LogicalPlan::Window { schema, .. } => {
            *schema = schema.with_qualifier(alias);
        }
        LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. } => {
            **input = apply_relation_alias(input.take(), alias);
        }
        LogicalPlan::WithCtes { body, .. } => {
            **body = apply_relation_alias(body.take(), alias);
        }
        LogicalPlan::Unnest { input, fields, .. } => {
            **input = apply_relation_alias(input.take(), alias);
            for field in fields {
                field.qualifier = Some(alias.to_owned());
            }
        }
    }
    plan
}

fn extract_table_fn_string_arg(expr: &SqlExpr, func_name: &str) -> exn::Result<String, SqlError> {
    match &expr.kind {
        ExprKind::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => {
                if s.trim().is_empty() {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "{func_name}() requires a non-empty path or URI string"
                    )));
                }
                Ok(s.clone())
            }
            _ => Err(exn::Exn::new(SqlError::invalid_sql(format!(
                "{func_name}() expected a string literal path/URI"
            )))),
        },
        _ => Err(exn::Exn::new(SqlError::invalid_sql(format!(
            "{func_name}() expected a string literal path/URI"
        )))),
    }
}

fn extract_table_fn_int_arg(
    expr: &SqlExpr,
    func_name: &str,
    arg_name: &str,
) -> exn::Result<i64, SqlError> {
    match &expr.kind {
        ExprKind::Value(v) => match &v.value {
            Value::Number(n) => n.parse::<i64>().map_err(|e| {
                exn::Exn::new(SqlError::invalid_sql(format!(
                    "{func_name}() invalid integer for {arg_name}: '{n}' ({e})"
                )))
            }),
            _ => Err(exn::Exn::new(SqlError::invalid_sql(format!(
                "{func_name}() expected integer for {arg_name}"
            )))),
        },
        ExprKind::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr: inner,
        } => {
            if let ExprKind::Value(value) = &inner.kind
                && let Value::Number(raw) = &value.value
            {
                return format!("-{raw}").parse::<i64>().map_err(|error| {
                    let message =
                        format!("{func_name}() invalid integer for {arg_name}: '-{raw}' ({error})");
                    let code = if matches!(
                        error.kind(),
                        std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow
                    ) {
                        goose_ir::ErrorCode::Overflow
                    } else {
                        goose_ir::ErrorCode::InvalidSql
                    };
                    SqlError::new(code, message).into()
                });
            }
            extract_table_fn_int_arg(inner, func_name, arg_name)?
                .checked_neg()
                .ok_or_else(|| {
                    SqlError::overflow(format!("{func_name}() integer {arg_name} is out of range"))
                        .into()
                })
        }
        _ => Err(exn::Exn::new(SqlError::invalid_sql(format!(
            "{func_name}() expected integer for {arg_name}"
        )))),
    }
}

fn text_option_string<'a>(expr: &'a SqlExpr, key: &str) -> exn::Result<&'a str, SqlError> {
    if let ExprKind::Value(v) = &expr.kind
        && let Value::SingleQuotedString(s) = &v.value
    {
        return Ok(s);
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "'{key}' requires a string literal"
    )))
}

pub(super) fn custom_format_spec(
    driver: &str,
    location: &str,
    options: BTreeMap<String, String>,
) -> exn::Result<TableFunctionSpec, SqlError> {
    if options.contains_key("uri") || options.contains_key("") {
        exn::bail!(SqlError::invalid_sql("Invalid custom scan option name"));
    }
    Ok(TableFunctionSpec::CustomFormat {
        driver: driver.to_owned(),
        location: location.to_owned(),
        options,
    })
}

fn bind_file_table_function(
    provider: &dyn SchemaProvider,
    func_name: &str,
    args: &[ast::FunctionArg],
) -> exn::Result<TableFunctionSpec, SqlError> {
    let mut custom = false;
    let kind = match func_name {
        "read_parquet" => "parquet",
        "read_goose" => "goose",
        "read_json" | "read_ndjson" | "read_jsonl" => "jsonl",
        "read_csv" => "csv",
        "read_tsv" => "tsv",
        "read_avro" => "avro",
        "iceberg_scan" | "read_iceberg" => "iceberg",
        "iceberg_diff" => "iceberg_diff",
        other => {
            let driver = other.strip_prefix("read_").filter(|driver| {
                SinkFormat::from_str_or_custom(driver)
                    .is_ok_and(|format| format.custom_driver() == Some(*driver))
                    && provider.has_custom_format(driver)
            });
            let Some(driver) = driver else {
                let suggestion = super::scope::suggest_name(
                    other,
                    [
                        "read_parquet",
                        "read_goose",
                        "read_json",
                        "read_ndjson",
                        "read_jsonl",
                        "read_csv",
                        "read_tsv",
                        "read_avro",
                        "iceberg_scan",
                        "read_iceberg",
                        "iceberg_diff",
                        "range",
                        "generate_series",
                        "sample",
                        "sample_datasets",
                        "sample_queries",
                    ],
                );
                let mut message = format!("Unsupported table function '{other}'");
                if let Some(name) = suggestion {
                    message.push_str(&format!(". Did you mean '{name}'?"));
                }
                exn::bail!(SqlError::invalid_sql(message));
            };
            custom = true;
            driver
        }
    };

    if args.is_empty() {
        exn::bail!(SqlError::invalid_sql(format!(
            "{func_name}() requires at least one path or URI argument"
        )));
    }

    let mut uri: Option<String> = None;
    let mut snapshot_id: Option<i64> = None;
    let mut from_snapshot_id: Option<i64> = None;
    let mut to_snapshot_id: Option<i64> = None;
    let mut positional_idx = 0usize;
    let mut options = Vec::new();
    let mut custom_options = BTreeMap::new();
    let mut seen = HashSet::new();
    for arg in args {
        let (name, expr) = match arg {
            ast::FunctionArg::Named {
                name,
                arg: ast::FunctionArgExpr::Expr(expr),
                ..
            } => (Some(name.value.as_str()), expr),
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(SqlExpr {
                kind:
                    ExprKind::BinaryOp {
                        left,
                        op: ast::BinaryOperator::Eq,
                        right,
                    },
                ..
            })) => {
                let name = match &left.kind {
                    ExprKind::Identifier(id) => id.value.as_str(),
                    ExprKind::Value(v) if matches!(v.value, Value::Null) => "null",
                    _ => exn::bail!(SqlError::invalid_sql("Expected an option name before '='")),
                };
                (Some(name), right.as_ref())
            }
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => (None, expr),
            _ => exn::bail!(SqlError::invalid_sql(format!(
                "{func_name}() received an unsupported argument"
            ))),
        };
        let name = if let Some(name) = name {
            name.to_ascii_lowercase()
        } else {
            positional_idx += 1;
            match (positional_idx, kind) {
                (1, _) => "uri",
                (2, "goose") => "table",
                (2, "iceberg") => "snapshot_id",
                (2, "iceberg_diff") => "from_snapshot_id",
                (3, "iceberg_diff") => "to_snapshot_id",
                _ => exn::bail!(SqlError::invalid_sql(format!(
                    "{func_name}() received unexpected positional argument #{positional_idx}"
                ))),
            }
            .to_owned()
        };
        let key = match (custom, name.as_str()) {
            (false, "null") => "nullstr",
            (false, "types") => "columns",
            (false, "path" | "location") => "uri",
            (false, "snapshot") => "snapshot_id",
            (false, "from_snapshot") => "from_snapshot_id",
            (false, "to_snapshot") => "to_snapshot_id",
            (_, key) => key,
        };
        if !seen.insert(key.to_owned()) {
            exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate {func_name}() option '{key}'"
            )));
        }
        match (kind, key) {
            (_, "uri") => uri = Some(extract_table_fn_string_arg(expr, func_name)?),
            _ if custom => {
                custom_options.insert(key.to_owned(), text_option_string(expr, key)?.to_owned());
            }
            ("goose", "table") => options.push((
                key.to_owned(),
                extract_table_fn_string_arg(expr, func_name)?,
            )),
            ("iceberg", "snapshot_id") => {
                let id = extract_table_fn_int_arg(expr, func_name, key)?;
                if id < 0 {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "{func_name}() option '{key}' must be non-negative"
                    )));
                }
                snapshot_id = Some(id);
            }
            ("iceberg_diff", "from_snapshot_id" | "to_snapshot_id") => {
                let parsed = if matches!(&expr.kind, ExprKind::Value(v) if matches!(v.value, Value::Null))
                {
                    None
                } else {
                    let id = extract_table_fn_int_arg(expr, func_name, key)?;
                    if id < 0 {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "{func_name}() option '{key}' must be >= 0 or NULL"
                        )));
                    }
                    Some(id)
                };
                if key == "from_snapshot_id" {
                    from_snapshot_id = parsed;
                } else {
                    to_snapshot_id = parsed;
                }
            }
            ("csv" | "tsv", "sample_size") => {
                let count = extract_table_fn_int_arg(expr, func_name, key)?;
                if count <= 0 {
                    exn::bail!(SqlError::invalid_sql(
                        "sample_size requires a positive integer"
                    ));
                }
                options.push((key.to_owned(), count.to_string()));
            }
            ("csv" | "tsv", "quote" | "delimiter" | "escape") => {
                let raw = text_option_string(expr, key)?;
                let value = if raw == r"\\" {
                    "\\"
                } else if key == "delimiter" && raw == r"\t" {
                    "\t"
                } else {
                    raw
                };
                if value.len() != 1 {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "'{key}' requires a single-byte string"
                    )));
                }
                options.push((key.to_owned(), value.to_owned()));
            }
            ("csv" | "tsv" | "jsonl", "ignore_errors")
            | ("csv" | "tsv", "header" | "all_varchar" | "null_padding")
            | ("parquet" | "avro" | "csv" | "tsv" | "jsonl", "filename") => {
                let ExprKind::Value(v) = &expr.kind else {
                    exn::bail!(SqlError::invalid_sql(format!("'{key}' requires a boolean")));
                };
                let Value::Boolean(value) = &v.value else {
                    exn::bail!(SqlError::invalid_sql(format!("'{key}' requires a boolean")));
                };
                options.push((key.to_owned(), value.to_string()));
            }
            ("csv" | "tsv", "nullstr") => {
                let values = match &expr.kind {
                    ExprKind::Array(array) => array.as_slice(),
                    ExprKind::Tuple(values) => values,
                    _ => std::slice::from_ref(expr),
                };
                for value in values {
                    options.push((key.to_owned(), text_option_string(value, key)?.to_owned()));
                }
            }
            ("csv" | "tsv", "columns") => {
                let ExprKind::Map(entries) = &expr.kind else {
                    exn::bail!(SqlError::invalid_sql(
                        "'columns' requires a map literal such as {'col': 'VARCHAR'}"
                    ));
                };
                let mut seen_cols = HashSet::new();
                for (col_expr, ty_expr) in entries {
                    let col_name = match &col_expr.kind {
                        ExprKind::Identifier(id) => id.value.as_str(),
                        _ => text_option_string(col_expr, key)?,
                    };
                    if col_name.is_empty() {
                        exn::bail!(SqlError::invalid_sql(
                            "'columns' column name cannot be empty"
                        ));
                    }
                    if !seen_cols.insert(col_name.to_ascii_lowercase()) {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Duplicate column override '{col_name}' in '{key}'"
                        )));
                    }
                    let ty_raw = text_option_string(ty_expr, key)?;
                    let parsed = goose_parser::parse_data_type(ty_raw).map_err(|e| {
                        SqlError::invalid_sql(format!(
                            "Invalid SQL type '{ty_raw}' for column '{col_name}': {e}"
                        ))
                    })?;
                    let dt = super::expr::bind_data_type(&parsed)?;
                    options.push(("column_type".to_owned(), format!("{col_name}={dt}")));
                }
            }
            _ => exn::bail!(SqlError::invalid_sql(format!(
                "{func_name}() does not support named argument '{key}'"
            ))),
        }
    }
    let uri = uri.ok_or_else(|| {
        SqlError::invalid_sql(format!("{func_name}() requires a path or URI argument"))
    })?;
    if custom {
        return custom_format_spec(kind, &uri, custom_options);
    }
    if kind == "iceberg_diff" {
        return Ok(TableFunctionSpec::IcebergDiff {
            location: uri,
            from_snapshot_id,
            to_snapshot_id,
        });
    }
    Ok(TableFunctionSpec::File {
        format: kind.to_owned(),
        location: uri,
        snapshot_id,
        timestamp_ms: None,
        options,
    })
}

fn apply_insert_csv_hint(spec: &mut TableFunctionSpec, hint: &super::InsertCsvHint) {
    let TableFunctionSpec::File {
        format, options, ..
    } = spec
    else {
        return;
    };
    if !matches!(format.as_str(), "csv" | "tsv") {
        return;
    }
    if options
        .iter()
        .any(|(k, v)| k == "all_varchar" && v == "true")
        || options.iter().any(|(k, _)| {
            matches!(
                k.as_str(),
                "column_type" | "column_type_hint" | "column_type_pos"
            )
        })
    {
        return;
    }
    let header_false = options.iter().any(|(k, v)| k == "header" && v == "false");
    match hint {
        super::InsertCsvHint::ByName(cols) if !header_false => {
            for (name, dt) in cols {
                options.push(("column_type_hint".to_owned(), format!("{name}={dt}")));
            }
        }
        super::InsertCsvHint::ByPosition(types) => {
            for dt in types {
                options.push(("column_type_pos".to_owned(), dt.to_string()));
            }
        }
        super::InsertCsvHint::ByName(_) => {}
    }
}

/// A column alias list may rename a prefix of the relation's columns, each to a distinct name.
fn validate_column_aliases(
    names: &[ast::TableAliasColumnDef],
    available: usize,
) -> exn::Result<(), SqlError> {
    if let Some(extra) = names.get(available) {
        exn::bail!(
            SqlError::invalid_sql(format!(
                "Column alias list names {} columns, but the relation has {available}",
                names.len()
            ))
            .with_span(extra.name.span)
        );
    }
    let mut declared = std::collections::HashSet::new();
    for alias in names {
        let name = declared_name(&alias.name);
        if !declared.insert(name.clone()) {
            exn::bail!(
                SqlError::invalid_sql(format!("Duplicate column alias '{name}'"))
                    .with_span(alias.name.span)
            );
        }
    }
    Ok(())
}

pub(super) fn rename_table_columns(
    plan: LogicalPlan,
    names: &[ast::TableAliasColumnDef],
) -> exn::Result<LogicalPlan, SqlError> {
    if names.is_empty() {
        return Ok(plan);
    }
    let input = plan.schema();
    validate_column_aliases(names, input.len())?;
    let mut fields = input.fields;
    let mut exprs = Vec::with_capacity(fields.len());
    for (i, f) in fields.iter_mut().enumerate() {
        let expr = col_ref(f);
        if let Some(alias) = names.get(i) {
            f.name = declared_name(&alias.name);
            f.id = next_column_id();
        }
        exprs.push(expr);
    }
    Ok(LogicalPlan::Project {
        input: Box::new(plan),
        exprs,
        schema: Schema::new(fields),
    })
}
