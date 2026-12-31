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

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::UntypedExpr;

use crate::binder::InsertCsvHint;
use crate::binder::SqlBinder;
use crate::binder::expr::SelectAliases;
use crate::binder::expr::bind_data_type;
use crate::binder::query::reject_unnest;
use crate::binder::scan::IcebergMetadataTable;
use crate::binder::scan::ScanFileFormat;
use crate::binder::scan::TableFunctionSpec;
use crate::binder::scan::TimeTravel;
use crate::binder::scan::custom_format_spec;
use crate::binder::scan::supports_bool_file_option;
use crate::binder::scan::validate_sample_size;
use crate::binder::scan::validate_single_byte_option;
use crate::binder::scope::BindScope;
use crate::binder::scope::ident_parts;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::TableFactor;
use crate::syntax::ast::Value;

/// One built-in table function and its accepted call shapes.
#[derive(Clone, Copy, Debug)]
pub struct TableFunctionSignature {
    pub name: &'static str,
    pub signatures: &'static str,
}

/// Every built-in table function. Binder dispatch, typo suggestions and `system.functions`
/// all read this list.
pub const TABLE_FUNCTIONS: &[TableFunctionSignature] = &[
    TableFunctionSignature {
        name: "read_parquet",
        signatures: "read_parquet(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_csv",
        signatures: "read_csv(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_tsv",
        signatures: "read_tsv(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_jsonl",
        signatures: "read_jsonl(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_avro",
        signatures: "read_avro(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_goose",
        signatures: "read_goose(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "read_iceberg",
        signatures: "read_iceberg(path VARCHAR [, option => value ...])",
    },
    TableFunctionSignature {
        name: "iceberg_snapshots",
        signatures: "iceberg_snapshots(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_history",
        signatures: "iceberg_history(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_files",
        signatures: "iceberg_files(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_manifests",
        signatures: "iceberg_manifests(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_partitions",
        signatures: "iceberg_partitions(target VARCHAR)",
    },
    TableFunctionSignature {
        name: "iceberg_diff",
        signatures: "iceberg_diff(target VARCHAR, from_version BIGINT, to_version BIGINT)",
    },
    TableFunctionSignature {
        name: "range",
        signatures: "range(stop) | range(start, stop [, step])",
    },
    TableFunctionSignature {
        name: "generate_series",
        signatures: "generate_series(stop) | generate_series(start, stop [, step])",
    },
    TableFunctionSignature {
        name: "sample",
        signatures: "sample(dataset VARCHAR, table VARCHAR)",
    },
    TableFunctionSignature {
        name: "sample_datasets",
        signatures: "sample_datasets()",
    },
    TableFunctionSignature {
        name: "sample_queries",
        signatures: "sample_queries(dataset VARCHAR)",
    },
];

pub(crate) struct SeriesTableFn<'a> {
    pub(crate) lateral: bool,
    pub(crate) kind: &'static str,
    pub(crate) args: &'a [ast::FunctionArg],
    pub(crate) with_ordinality: bool,
    pub(crate) version: Option<&'a ast::TableVersion>,
    pub(crate) alias: Option<&'a ast::TableAlias>,
    pub(crate) sample: Option<&'a ast::TableSample>,
    pub(crate) span: Option<goose_parser::SourceSpan>,
}

pub(crate) enum PreparedSeries {
    ConstantRange,
    Unnest {
        expr: goose_ir::Expr,
        uses_left: bool,
    },
}

pub(crate) fn series_table_function(factor: &TableFactor) -> Option<SeriesTableFn<'_>> {
    let TableFactor::Table {
        lateral,
        name,
        args: Some(args),
        with_ordinality,
        version,
        alias,
        sample,
    } = factor
    else {
        return None;
    };
    let parts = ident_parts(name);
    let [part] = parts.as_slice() else {
        return None;
    };
    if part.quoted {
        return None;
    }
    let kind = if part.value.eq_ignore_ascii_case("generate_series") {
        "generate_series"
    } else if part.value.eq_ignore_ascii_case("range") {
        "range"
    } else {
        return None;
    };
    Some(SeriesTableFn {
        lateral: *lateral,
        kind,
        args: args.as_slice(),
        with_ordinality: *with_ordinality,
        version: version.as_ref(),
        alias: alias.as_ref(),
        sample: sample.as_deref(),
        span: name.0.last().and_then(|id| id.span),
    })
}

fn is_interval_step(expr: &SqlExpr) -> bool {
    matches!(expr.kind, ExprKind::Interval(_))
        || matches!(
            &expr.kind,
            ExprKind::UnaryOp {
                op: ast::UnaryOperator::Minus,
                expr: inner,
            } if matches!(inner.kind, ExprKind::Interval(_))
        )
}

impl SqlBinder<'_> {
    pub(crate) fn prepare_series(
        &self,
        series: &SeriesTableFn<'_>,
        left_scope: &BindScope,
    ) -> exn::Result<PreparedSeries, SqlError> {
        if series.version.is_some() {
            return Ok(PreparedSeries::ConstantRange);
        }
        if series.args.is_empty() || series.args.len() > 3 {
            exn::bail!(SqlError::invalid_sql(format!(
                "{}() requires one to three arguments",
                series.kind
            )));
        }
        let arg_exprs = series
            .args
            .iter()
            .map(|arg| match arg {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => Ok(expr),
                _ => Err(SqlError::invalid_sql(format!(
                    "{}() requires positional scalar arguments",
                    series.kind
                ))),
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;

        let aliases = SelectAliases::new();
        if arg_exprs.get(2).is_some_and(|e| is_interval_step(e)) {
            let mut uses_scope = false;
            let mut has_null = false;
            let registry = goose_function::FuncRegistry::get();
            let check_schema = self.schema_with_specials(&left_scope.schema());
            for raw in &arg_exprs[..2] {
                let lowered = self.lower_expr(raw, left_scope, &aliases)?;
                let correlated = lowered.any_expr(&mut |e| {
                    matches!(
                        e,
                        UntypedExpr::Column { .. }
                            | UntypedExpr::OuterColumn { .. }
                            | UntypedExpr::ScalarSubquery(_)
                            | UntypedExpr::Exists { .. }
                            | UntypedExpr::InSubquery { .. }
                    )
                });
                uses_scope |= correlated;
                if !correlated {
                    let typed = goose_function::type_check(lowered, &check_schema)
                        .map_err(SqlError::from_function)
                        .map_err(|err| SqlError::at_span(err, raw.span))?;
                    if matches!(
                        registry.eval_constant_expr(&typed),
                        Some(ScalarValue::Null(_))
                    ) {
                        has_null = true;
                    }
                }
            }
            if !uses_scope && !has_null && !series.with_ordinality {
                return Ok(PreparedSeries::ConstantRange);
            }
            exn::bail!(SqlError::type_mismatch(
                "GENERATE_SERIES expects integer arguments"
            ));
        }

        let mut lowered = Vec::with_capacity(arg_exprs.len());
        let mut uses_left = false;
        let mut uses_outer = false;
        let mut has_subquery = false;
        for raw in &arg_exprs {
            let expr = self.lower_expr(raw, left_scope, &aliases)?;
            uses_left |= expr.any_expr(&mut |e| matches!(e, UntypedExpr::Column { .. }));
            uses_outer |= expr.any_expr(&mut |e| matches!(e, UntypedExpr::OuterColumn { .. }));
            has_subquery |= expr.any_expr(&mut |e| {
                matches!(
                    e,
                    UntypedExpr::ScalarSubquery(_)
                        | UntypedExpr::Exists { .. }
                        | UntypedExpr::InSubquery { .. }
                )
            });
            lowered.push(expr);
        }

        let registry = goose_function::FuncRegistry::get();
        if !uses_left && !uses_outer && !has_subquery {
            let empty_schema = self.schema_with_specials(&Schema::empty());
            let mut all_const = true;
            let mut has_null = false;
            let mut is_temporal = false;
            for (raw, expr) in arg_exprs.iter().zip(&lowered) {
                let typed = goose_function::type_check(expr.clone(), &empty_schema)
                    .map_err(SqlError::from_function)
                    .map_err(|err| SqlError::at_span(err, raw.span))?;
                match registry.eval_constant_expr(&typed) {
                    Some(ScalarValue::Null(_)) => has_null = true,
                    Some(ScalarValue::Date32(_) | ScalarValue::TimestampMicros(_)) => {
                        is_temporal = true;
                    }
                    Some(_) => {}
                    None => all_const = false,
                }
            }
            if !series.with_ordinality
                && !has_null
                && (!series.lateral || (all_const && is_temporal))
            {
                return Ok(PreparedSeries::ConstantRange);
            }
        }

        let mut call_args = Vec::with_capacity(lowered.len().max(2));
        if lowered.len() == 1 {
            call_args.push(UntypedExpr::Literal(ScalarValue::Int64(0)));
        }
        call_args.extend(lowered);
        let func = if series.kind == "generate_series" {
            ScalarFunc::GenerateSeries
        } else {
            ScalarFunc::Range
        };
        let check_schema = self.schema_with_specials(&left_scope.schema());
        let expr = goose_function::type_check(
            UntypedExpr::ScalarFunction {
                func,
                args: call_args,
            },
            &check_schema,
        )
        .map_err(SqlError::from_function)?;
        reject_unnest(&expr, &format!("{} arguments", series.kind))?;
        if self.contains_aggregate(&expr)
            || self.contains_window(&expr)
            || self.contains_grouping(&expr)
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "{}() arguments cannot use aggregate, window or grouping functions",
                series.kind
            )));
        }
        if let goose_ir::Expr::ScalarFunction { args, .. } = &expr
            && args.len() == 3
            && registry.eval_constant_expr(&args[2]) == Some(ScalarValue::Int64(0))
        {
            exn::bail!(SqlError::invalid_sql("Range step must be nonzero"));
        }
        Ok(PreparedSeries::Unnest { expr, uses_left })
    }

    pub(crate) fn bind_range_table_function(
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
                (step, Some(crate::binder::expr::unit_name(unit).to_owned()))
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
}

fn string_literal<'a>(
    binder: &'a SqlBinder<'_>,
    expr: &'a SqlExpr,
) -> exn::Result<Option<&'a str>, SqlError> {
    let ExprKind::Value(v) = &expr.kind else {
        return Ok(None);
    };
    Ok(match &v.value {
        Value::String(s) => Some(s),
        Value::Placeholder(token) => match binder
            .parameter(token)
            .map_err(|err| SqlError::at_span(err, expr.span))?
        {
            ScalarValue::Utf8(s) => Some(s),
            _ => None,
        },
        _ => None,
    })
}

fn extract_table_fn_string_arg(
    binder: &SqlBinder<'_>,
    expr: &SqlExpr,
    func_name: &str,
) -> exn::Result<String, SqlError> {
    if let Some(s) = string_literal(binder, expr)? {
        if s.trim().is_empty() {
            exn::bail!(SqlError::invalid_sql(format!(
                "{func_name}() requires a non-empty path or URI string"
            )));
        }
        return Ok(s.to_owned());
    }
    Err(exn::Exn::new(SqlError::invalid_sql(format!(
        "{func_name}() expected a string literal path/URI"
    ))))
}

fn extract_table_fn_int_arg(
    binder: &SqlBinder<'_>,
    expr: &SqlExpr,
    func_name: &str,
    arg_name: &str,
) -> exn::Result<i64, SqlError> {
    match &expr.kind {
        ExprKind::Value(v) => match &v.value {
            Value::Placeholder(token) => binder.integer_parameter(token, expr.span),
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
            extract_table_fn_int_arg(binder, inner, func_name, arg_name)?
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

fn text_option_string<'a>(
    binder: &'a SqlBinder<'_>,
    expr: &'a SqlExpr,
    key: &str,
) -> exn::Result<&'a str, SqlError> {
    if let Some(s) = string_literal(binder, expr)? {
        return Ok(s);
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "'{key}' requires a string literal"
    )))
}

enum TableFnTarget<'a> {
    File(ScanFileFormat),
    IcebergMetadata(IcebergMetadataTable),
    IcebergDiff,
    Custom(&'a str),
}

pub(crate) fn bind_file_table_function(
    binder: &SqlBinder<'_>,
    func_name: &str,
    args: &[ast::FunctionArg],
) -> exn::Result<TableFunctionSpec, SqlError> {
    let target = if let Some(kind) = IcebergMetadataTable::from_table_function(func_name) {
        TableFnTarget::IcebergMetadata(kind)
    } else {
        match func_name {
            "read_parquet" => TableFnTarget::File(ScanFileFormat::Parquet),
            "read_goose" => TableFnTarget::File(ScanFileFormat::Goose),
            "read_jsonl" => TableFnTarget::File(ScanFileFormat::Jsonl),
            "read_csv" => TableFnTarget::File(ScanFileFormat::Csv),
            "read_tsv" => TableFnTarget::File(ScanFileFormat::Tsv),
            "read_avro" => TableFnTarget::File(ScanFileFormat::Avro),
            "read_iceberg" => TableFnTarget::File(ScanFileFormat::Iceberg),
            "iceberg_diff" => TableFnTarget::IcebergDiff,
            other => {
                let driver = other.strip_prefix("read_").filter(|driver| {
                    SinkFormat::from_str_or_custom(driver)
                        .is_ok_and(|format| format.custom_driver() == Some(*driver))
                        && binder.provider.has_custom_format(driver)
                });
                let Some(driver) = driver else {
                    let suggestion = match other {
                        "iceberg_scan" => Some("read_iceberg"),
                        "read_json" | "read_ndjson" => Some("read_jsonl"),
                        _ => goose_parser::suggest_similar(
                            other,
                            TABLE_FUNCTIONS.iter().map(|f| f.name),
                        ),
                    };
                    let mut message = format!("Unsupported table function '{other}'");
                    if let Some(name) = suggestion {
                        message.push_str(&format!(". Did you mean '{name}'?"));
                    }
                    exn::bail!(SqlError::invalid_sql(message));
                };
                TableFnTarget::Custom(driver)
            }
        }
    };

    if args.is_empty() {
        exn::bail!(SqlError::invalid_sql(format!(
            "{func_name}() requires at least one path or URI argument"
        )));
    }

    let is_custom = matches!(target, TableFnTarget::Custom(_));
    let mut uri: Option<String> = None;
    let mut time_travel: Option<TimeTravel> = None;
    let mut from_snapshot_id: Option<i64> = None;
    let mut to_snapshot_id: Option<i64> = None;
    let mut positional_idx = 0usize;
    let mut options = Vec::new();
    let mut custom_options = Vec::new();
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
            match (positional_idx, &target) {
                (1, _) => "uri",
                (2, TableFnTarget::File(ScanFileFormat::Goose)) => "table",
                (2, TableFnTarget::File(ScanFileFormat::Iceberg)) => "snapshot_id",
                (2, TableFnTarget::IcebergDiff) => "from_snapshot_id",
                (3, TableFnTarget::IcebergDiff) => "to_snapshot_id",
                _ => exn::bail!(SqlError::invalid_sql(format!(
                    "{func_name}() received unexpected positional argument #{positional_idx}"
                ))),
            }
            .to_owned()
        };
        let is_iceberg_target = matches!(
            target,
            TableFnTarget::IcebergMetadata(_) | TableFnTarget::IcebergDiff
        );
        let key = match (is_custom, name.as_str()) {
            (false, "null") => "nullstr",
            (false, "types") => "columns",
            (false, "path" | "location") => "uri",
            (false, "target") if is_iceberg_target => "uri",
            (false, "snapshot") => "snapshot_id",
            (false, "from_snapshot") => "from_snapshot_id",
            (false, "to_snapshot") => "to_snapshot_id",
            (false, "from_version") if matches!(target, TableFnTarget::IcebergDiff) => {
                "from_snapshot_id"
            }
            (false, "to_version") if matches!(target, TableFnTarget::IcebergDiff) => {
                "to_snapshot_id"
            }
            (_, key) => key,
        };
        if !seen.insert(key.to_owned()) {
            exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate {func_name}() option '{key}'"
            )));
        }
        if key == "uri" {
            uri = Some(extract_table_fn_string_arg(binder, expr, func_name)?);
            continue;
        }
        match &target {
            TableFnTarget::Custom(_) => {
                custom_options.push((
                    key.to_owned(),
                    text_option_string(binder, expr, key)?.to_owned(),
                ));
            }
            TableFnTarget::IcebergMetadata(_) => exn::bail!(SqlError::invalid_sql(format!(
                "{func_name}() does not support named argument '{key}'"
            ))),
            TableFnTarget::IcebergDiff => match key {
                "from_snapshot_id" | "to_snapshot_id" => {
                    let null = match &expr.kind {
                        ExprKind::Value(v) => match &v.value {
                            Value::Null => true,
                            Value::Placeholder(token) => binder.parameter(token)?.is_null(),
                            _ => false,
                        },
                        _ => false,
                    };
                    let parsed = if null {
                        None
                    } else {
                        let id = extract_table_fn_int_arg(binder, expr, func_name, key)?;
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
                _ => exn::bail!(SqlError::invalid_sql(format!(
                    "{func_name}() does not support named argument '{key}'"
                ))),
            },
            TableFnTarget::File(format) => match (*format, key) {
                (ScanFileFormat::Goose, "table") => options.push((
                    key.to_owned(),
                    extract_table_fn_string_arg(binder, expr, func_name)?,
                )),
                (ScanFileFormat::Iceberg, "snapshot_id") => {
                    if time_travel.is_some() {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "{func_name}() cannot combine multiple Iceberg time-travel selectors"
                        )));
                    }
                    let id = extract_table_fn_int_arg(binder, expr, func_name, key)?;
                    if id < 0 {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "{func_name}() option '{key}' must be non-negative"
                        )));
                    }
                    time_travel = Some(TimeTravel::SnapshotId(id));
                }
                (ScanFileFormat::Iceberg, "branch" | "tag") => {
                    if time_travel.is_some() {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "{func_name}() cannot combine multiple Iceberg time-travel selectors"
                        )));
                    }
                    let ref_name = extract_table_fn_string_arg(binder, expr, func_name)?;
                    if ref_name.trim().is_empty() {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "{func_name}() option '{key}' must be non-empty"
                        )));
                    }
                    time_travel = Some(if key == "branch" {
                        TimeTravel::Branch(ref_name)
                    } else {
                        TimeTravel::Tag(ref_name)
                    });
                }
                (fmt, "sample_size") if fmt.is_delimited() => {
                    let count = extract_table_fn_int_arg(binder, expr, func_name, key)?;
                    options.push((key.to_owned(), validate_sample_size(count)?));
                }
                (fmt, "quote" | "delimiter" | "escape") if fmt.is_delimited() => {
                    let raw = text_option_string(binder, expr, key)?;
                    options.push((key.to_owned(), validate_single_byte_option(key, raw)?));
                }
                (fmt, k) if supports_bool_file_option(fmt, k) => {
                    let ExprKind::Value(_) = &expr.kind else {
                        exn::bail!(SqlError::invalid_sql(format!("'{k}' requires a boolean")));
                    };
                    let goose_ir::Expr::Literal(ScalarValue::Boolean(value)) =
                        binder.bind_expr(expr, &BindScope::default())?
                    else {
                        exn::bail!(SqlError::invalid_sql(format!("'{k}' requires a boolean")));
                    };
                    options.push((k.to_owned(), value.to_string()));
                }
                (fmt, "nullstr") if fmt.is_delimited() => {
                    let values = match &expr.kind {
                        ExprKind::Array(array) => array.as_slice(),
                        ExprKind::Tuple(values) => values,
                        _ => std::slice::from_ref(expr),
                    };
                    for value in values {
                        options.push((
                            key.to_owned(),
                            text_option_string(binder, value, key)?.to_owned(),
                        ));
                    }
                }
                (fmt, "columns") if fmt.is_delimited() => {
                    let ExprKind::Map(entries) = &expr.kind else {
                        exn::bail!(SqlError::invalid_sql(
                            "'columns' requires a map literal such as {'col': 'VARCHAR'}"
                        ));
                    };
                    let mut seen_cols = HashSet::new();
                    for (col_expr, ty_expr) in entries {
                        let col_name = match &col_expr.kind {
                            ExprKind::Identifier(id) => id.value.as_str(),
                            _ => text_option_string(binder, col_expr, key)?,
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
                        let ty_raw = text_option_string(binder, ty_expr, key)?;
                        let parsed = goose_parser::parse_data_type(ty_raw).map_err(|e| {
                            SqlError::invalid_sql(format!(
                                "Invalid SQL type '{ty_raw}' for column '{col_name}': {e}"
                            ))
                        })?;
                        let dt = bind_data_type(&parsed)?;
                        options.push(("column_type".to_owned(), format!("{col_name}={dt}")));
                    }
                }
                _ => exn::bail!(SqlError::invalid_sql(format!(
                    "{func_name}() does not support named argument '{key}'"
                ))),
            },
        }
    }
    let uri = uri.ok_or_else(|| {
        SqlError::invalid_sql(format!("{func_name}() requires a path or URI argument"))
    })?;
    match target {
        TableFnTarget::Custom(driver) => custom_format_spec(driver, &uri, custom_options),
        TableFnTarget::IcebergMetadata(metadata_table) => Ok(TableFunctionSpec::IcebergMetadata {
            table: uri,
            metadata_table,
        }),
        TableFnTarget::IcebergDiff => Ok(TableFunctionSpec::IcebergDiff {
            location: uri,
            from_snapshot_id,
            to_snapshot_id,
        }),
        TableFnTarget::File(format) => Ok(TableFunctionSpec::File {
            format,
            location: uri,
            time_travel,
            options,
        }),
    }
}

pub(crate) fn apply_insert_csv_hint(spec: &mut TableFunctionSpec, hint: &InsertCsvHint) {
    let TableFunctionSpec::File {
        format, options, ..
    } = spec
    else {
        return;
    };
    if !format.is_delimited() {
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
        InsertCsvHint::ByName(cols) if !header_false => {
            for (name, dt) in cols {
                options.push(("column_type_hint".to_owned(), format!("{name}={dt}")));
            }
        }
        InsertCsvHint::ByPosition(types) => {
            for dt in types {
                options.push(("column_type_pos".to_owned(), dt.to_string()));
            }
        }
        InsertCsvHint::ByName(_) => {}
    }
}
