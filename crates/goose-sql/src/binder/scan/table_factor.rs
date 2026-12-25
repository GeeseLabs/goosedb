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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::UnnestMode;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::scalar_fn;

use super::IcebergMetadataTable;
use super::ResolvedTableSource;
use super::ScanFileFormat;
use super::TableFunctionSpec;
use super::TimeTravel;
use super::rename_table_columns;
use super::table_fn::apply_insert_csv_hint;
use super::table_fn::bind_file_table_function;
use super::validate_column_aliases;
use crate::binder::SqlBinder;
use crate::binder::declared_name;
use crate::binder::expr::object_name_str;
use crate::binder::join;
use crate::binder::query::reject_unnest;
use crate::binder::sample;
use crate::binder::scope::BindScope;
use crate::binder::scope::ScopeCol;
use crate::binder::scope::fold_unquoted_parts;
use crate::binder::scope::ident_parts;
use crate::binder::scope::relation_candidates;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::TableFactor;
use crate::syntax::ast::Value;

struct UnnestJoinPlan<'a> {
    mode: UnnestMode,
    label: &'static str,
    exprs: Vec<goose_ir::Expr>,
    fields: Vec<Field>,
    outer: bool,
    on: Option<&'a SqlExpr>,
}

impl SqlBinder<'_> {
    pub(in crate::binder) fn unnest_field(&mut self, input: &Schema) -> Field {
        loop {
            let name = self.next_unique_col("unnest");
            if input.index_of(&name).is_none() {
                return Field::new(name, DataType::Variant, true).with_id(next_column_id());
            }
        }
    }

    pub(in crate::binder) fn bind_table_unnest(
        &mut self,
        plan: LogicalPlan,
        scope: BindScope,
        factor: &TableFactor,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        self.bind_unnest_join(plan, scope, factor, false, None)
    }

    pub(in crate::binder) fn bind_unnest_join(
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
        let mut fields = Vec::with_capacity(outputs);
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
            let name = columns.get(i).map(declared_name).unwrap_or_else(|| {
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
        self.finish_unnest_join(
            plan,
            scope,
            UnnestJoinPlan {
                mode: UnnestMode::Unnest,
                label: "UNNEST",
                exprs,
                fields,
                outer,
                on,
            },
        )
    }

    #[inline(never)]
    pub(in crate::binder) fn bind_table_flatten(
        &mut self,
        plan: LogicalPlan,
        scope: BindScope,
        factor: &TableFactor,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        self.bind_flatten_join(plan, scope, factor, false, None)
    }

    #[inline(never)]
    pub(in crate::binder) fn bind_flatten_join(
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
            scalar_fn(ScalarFunc::VariantGet, vec![input_expr, path_expr])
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
                .map(declared_name)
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

        self.finish_unnest_join(
            plan,
            scope,
            UnnestJoinPlan {
                mode: UnnestMode::Flatten,
                label: "FLATTEN",
                exprs: vec![target_expr],
                fields,
                outer,
                on,
            },
        )
    }

    fn finish_unnest_join(
        &self,
        plan: LogicalPlan,
        scope: BindScope,
        join: UnnestJoinPlan<'_>,
    ) -> exn::Result<(LogicalPlan, BindScope), SqlError> {
        let schema = plan.schema();
        let predicate = join.on.map(|on| self.bind_expr(on, &scope)).transpose()?;
        if let Some(on) = &predicate {
            reject_unnest(on, "JOIN ON")?;
            if !matches!(on.get_type(), DataType::Boolean | DataType::Null)
                || self.contains_window(on)
                || self.contains_grouping(on)
                || self.contains_aggregate(on)
            {
                exn::bail!(SqlError::invalid_sql(format!(
                    "{} join condition requires a scalar boolean",
                    join.label
                )));
            }
        }
        let mut filter = predicate;
        let outer_on = join.outer.then(|| {
            filter
                .take()
                .unwrap_or(goose_ir::Expr::Literal(ScalarValue::Boolean(true)))
        });
        goose_ir::plan::validate_unnest(
            &schema,
            &join.exprs,
            &join.fields,
            outer_on.as_ref(),
            join.mode,
        )
        .map_err(SqlError::from)?;
        let plan = LogicalPlan::Unnest {
            mode: join.mode,
            input: Box::new(plan),
            exprs: join.exprs,
            fields: join.fields,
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

    pub(in crate::binder) fn bind_table_version(
        &self,
        version: &ast::TableVersion,
    ) -> exn::Result<TimeTravel, SqlError> {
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
                Ok(TimeTravel::SnapshotId(id))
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
                Ok(TimeTravel::TimestampMs(timestamp_ms))
            }
            ast::TableVersion::Branch(_) | ast::TableVersion::Tag(_) => {
                let kind = if matches!(version, ast::TableVersion::Branch(_)) {
                    "BRANCH"
                } else {
                    "TAG"
                };
                let value = registry.eval_constant_expr(&bound).ok_or_else(|| {
                    SqlError::invalid_sql(format!(
                        "{kind} time travel requires a constant non-empty string ref name"
                    ))
                    .with_span(span)
                })?;
                let ScalarValue::Utf8(ref_name) = value else {
                    exn::bail!(
                        SqlError::invalid_sql(format!(
                            "{kind} time travel requires a constant non-empty string ref name"
                        ))
                        .with_span(span)
                    );
                };
                if ref_name.trim().is_empty() {
                    exn::bail!(
                        SqlError::invalid_sql(format!(
                            "Invalid Iceberg {kind} ref name: must be non-empty"
                        ))
                        .with_span(span)
                    );
                }
                if matches!(version, ast::TableVersion::Branch(_)) {
                    Ok(TimeTravel::Branch(ref_name))
                } else {
                    Ok(TimeTravel::Tag(ref_name))
                }
            }
        }
    }

    #[stacksafe::stacksafe]
    pub(in crate::binder) fn bind_table_factor(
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
            let time_travel = self.bind_table_version(version)?;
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
                let mut spec = bind_file_table_function(self.provider, &func_name, table_args)?;
                if let TableFunctionSpec::File {
                    time_travel: existing,
                    ..
                } = &mut spec
                {
                    if existing.is_some() {
                        exn::bail!(
                            SqlError::invalid_sql("Duplicate Iceberg time-travel specification")
                                .with_span(version.expr().span)
                        );
                    }
                    *existing = Some(time_travel);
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
                    format: ScanFileFormat::Iceberg,
                    location: part.value.clone(),
                    time_travel: Some(time_travel),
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
                && IcebergMetadataTable::parse(&declared_name(last)).is_some()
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
                time_travel,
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
            factor if join::is_unnest(factor) => {
                self.bind_table_unnest(LogicalPlan::one_row(), BindScope::default(), factor)
            }
            factor if join::is_flatten(factor) => {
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
                        self.bind_range_table_function(&func_name, table_args)?
                    } else {
                        sample::bind_sample_table_function(&func_name, table_args)?
                    }
                } else {
                    bind_file_table_function(self.provider, &func_name, table_args)?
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
                        && let Some(format) = ScanFileFormat::infer_from_location(&location)
                        && format.is_delimited()
                    {
                        let mut spec = TableFunctionSpec::File {
                            format,
                            location: location.clone(),
                            time_travel: None,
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
                        && let Some(metadata_table) =
                            IcebergMetadataTable::parse(&declared_name(last))
                    {
                        let parent_name = ast::ObjectName(name.0[..name.0.len() - 1].to_vec());
                        let parent_parts = ident_parts(&parent_name);
                        if let [part] = parent_parts.as_slice()
                            && self.resolve_cte(*part)?.is_some()
                        {
                            exn::bail!(SqlError::invalid_sql(format!(
                                "Iceberg metadata table '{metadata_table}' requires a named Iceberg table"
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
                                metadata_table,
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
                                metadata_table.as_str().to_owned(),
                            );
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
