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
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_parser::CreateConflict;

use crate::binder::SampleCatalogKind;
use crate::binder::SqlBinder;
use crate::binder::SqlStatement;
use crate::binder::TableFunctionSpec;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::OptionAtom;
use crate::syntax::ast::OptionValue;
use crate::syntax::ast::SampleArgument;
use crate::syntax::ast::SampleCall;
use crate::syntax::ast::SampleProcedure;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SampleDestination {
    Temporary,
    Durable {
        format: Option<SinkFormat>,
        location: Option<String>,
    },
}

impl SampleDestination {
    pub fn is_temporary(&self) -> bool {
        matches!(self, Self::Temporary)
    }

    pub fn format(&self) -> Option<&SinkFormat> {
        match self {
            Self::Temporary => None,
            Self::Durable { format, .. } => format.as_ref(),
        }
    }

    pub fn location(&self) -> Option<&str> {
        match self {
            Self::Temporary => None,
            Self::Durable { location, .. } => location.as_deref(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct SampleLoadSpec {
    pub dataset: String,
    pub scale_factor: Option<f64>,
    pub seed: Option<u64>,
    pub conflict: CreateConflict,
    pub destination: SampleDestination,
    pub prefix: Option<String>,
    pub suffix: Option<String>,
    pub tables: Option<Vec<String>>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
}

#[derive(Debug)]
pub(crate) enum BoundSampleCall {
    Load(Box<SampleLoadSpec>),
    Query(SampleQueryCall),
}

#[derive(Debug)]
pub(crate) struct SampleQueryCall {
    pub(crate) dataset: String,
    pub(crate) query_nr: i32,
}

pub fn load_sample_result_schema() -> Schema {
    Schema::new(vec![
        Field::new("table_name", DataType::Utf8, false),
        Field::new("rows", DataType::Int64, false),
        Field::new("format", DataType::Utf8, false),
        Field::new("bytes", DataType::Int64, false),
        Field::new("status", DataType::Utf8, false),
    ])
}

impl SqlBinder<'_> {
    pub(crate) fn bind_sample_call(
        &mut self,
        call: SampleCall,
    ) -> exn::Result<SqlStatement, SqlError> {
        match parse_sample_call(&call)? {
            BoundSampleCall::Load(spec) => {
                if let Some(format) = spec.destination.format() {
                    self.validate_registered_format(format)?;
                }
                if let Some(tables) = self.provider.sample_dataset_tables(&spec.dataset)?
                    && let Some(table) = spec
                        .tables
                        .iter()
                        .flatten()
                        .find(|table| !tables.contains(&table.as_str()))
                {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Unknown sample table '{}.{}'",
                        spec.dataset, table
                    )));
                }
                Ok(SqlStatement::LoadSample(spec))
            }
            BoundSampleCall::Query(call) => {
                let sql = self.provider.sample_query(&call.dataset, call.query_nr)?;
                if !["SELECT", "WITH", "VALUES"]
                    .iter()
                    .any(|word| crate::binder::first_word(sql).eq_ignore_ascii_case(word))
                {
                    exn::bail!(SqlError::invalid_sql("Sample query must be a SELECT query"));
                }
                let previous_dataset = self.sample_fallback_dataset.replace(call.dataset);
                let statement = self.bind_sql(sql);
                self.sample_fallback_dataset = previous_dataset;
                let SqlStatement::Query(plan) = statement? else {
                    exn::bail!(SqlError::invalid_sql("Sample query must be a SELECT query"));
                };
                Ok(SqlStatement::Query(plan))
            }
        }
    }
}

pub(crate) fn parse_sample_call(call: &SampleCall) -> exn::Result<BoundSampleCall, SqlError> {
    let args = call.arguments.as_slice();
    let (dataset, rest) = match call.procedure {
        SampleProcedure::LoadSample | SampleProcedure::SampleQuery => {
            let (arg, rest) = args.split_first().ok_or_else(|| {
                SqlError::invalid_sql("Expected sample dataset name").with_span(call.arguments_span)
            })?;
            let OptionValue::Scalar(OptionAtom::String(name, _)) = &arg.value else {
                exn::bail!(
                    SqlError::invalid_sql("Expected a string literal for dataset")
                        .with_span(arg.span)
                );
            };
            if arg.name.is_some() {
                exn::bail!(
                    SqlError::invalid_sql("Expected a positional dataset name").with_span(arg.span)
                );
            }
            (
                scan_component(name, "dataset").map_err(|e| {
                    let err = (*e).clone().with_span(arg.span);
                    e.raise(err)
                })?,
                rest,
            )
        }
    };
    if call.procedure.writes_tables() {
        return Ok(BoundSampleCall::Load(Box::new(parse_load_spec(
            dataset, rest,
        )?)));
    }
    let [arg] = rest else {
        let span = rest.get(1).map_or(call.arguments_span, |arg| arg.span);
        exn::bail!(SqlError::invalid_sql("Expected a single query number").with_span(span));
    };
    let query_nr = match &arg.value {
        OptionValue::Scalar(OptionAtom::Number(n)) if arg.name.is_none() => n.parse::<i32>().ok(),
        _ => None,
    }
    .filter(|n| *n > 0)
    .ok_or_else(|| {
        SqlError::invalid_sql("query_nr must be a positive 32-bit integer").with_span(arg.span)
    })?;
    Ok(BoundSampleCall::Query(SampleQueryCall {
        dataset,
        query_nr,
    }))
}

pub(crate) fn is_sample_table_function(name: &str) -> bool {
    matches!(name, "sample" | "sample_datasets" | "sample_queries")
}

pub(crate) fn bind_sample_table_function(
    func: &str,
    args: &[ast::FunctionArg],
) -> exn::Result<TableFunctionSpec, SqlError> {
    let (dataset, table, options) = match (func, args) {
        ("sample_datasets", []) => {
            return Ok(TableFunctionSpec::SampleCatalog(
                SampleCatalogKind::SampleDatasets,
            ));
        }
        ("sample_queries", []) => {
            return Ok(TableFunctionSpec::SampleCatalog(
                SampleCatalogKind::SampleQueries { dataset: None },
            ));
        }
        ("sample_queries", [dataset]) => {
            let dataset = sample_string_arg(dataset, "dataset")?;
            return Ok(TableFunctionSpec::SampleCatalog(
                SampleCatalogKind::SampleQueries {
                    dataset: Some(dataset),
                },
            ));
        }
        ("sample", [dataset, table, options @ ..]) => {
            (sample_string_arg(dataset, "dataset")?, table, options)
        }
        _ => exn::bail!(SqlError::invalid_sql(format!(
            "Invalid arguments to {func}()"
        ))),
    };

    let table = sample_string_arg(table, "table")?;
    let mut positional = 0;
    let mut saw_named = false;
    let mut scale_factor = None;
    let mut seed = None;
    for arg in options {
        let (name, expr) = scan_argument(arg)?;
        let key = match name {
            Some(name) => {
                saw_named = true;
                name.to_ascii_lowercase()
            }
            None if saw_named => exn::bail!(SqlError::invalid_sql(
                "Positional sample scan arguments must precede named arguments"
            )),
            None => {
                let positional_key = match positional {
                    0 => "sf",
                    1 => "seed",
                    _ => exn::bail!(SqlError::invalid_sql(
                        "Too many positional sample arguments"
                    )),
                };
                positional += 1;
                positional_key.to_owned()
            }
        };
        let key = canonical_option(&key);
        match key {
            "sf" if scale_factor.is_none() => {
                scale_factor = Some(parse_scale_factor(&scan_number_arg(expr, key)?)?);
            }
            "seed" if seed.is_none() => seed = Some(parse_seed(&scan_number_arg(expr, key)?)?),
            "sf" | "seed" => exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate sample scan option '{key}'"
            ))),
            _ => exn::bail!(SqlError::invalid_sql(format!(
                "Unknown sample scan option '{key}'"
            ))),
        }
    }
    Ok(TableFunctionSpec::Sample {
        dataset,
        table,
        scale_factor,
        seed,
    })
}

fn sample_string_arg(arg: &ast::FunctionArg, key: &str) -> exn::Result<String, SqlError> {
    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr {
        kind: ast::ExprKind::Value(value),
        ..
    })) = arg
        && let ast::Value::String(name) = &value.value
    {
        return scan_component(name, key);
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Sample {key} requires a string literal"
    )));
}

fn scan_argument(arg: &ast::FunctionArg) -> exn::Result<(Option<&str>, &ast::Expr), SqlError> {
    match arg {
        ast::FunctionArg::Named {
            name,
            arg: ast::FunctionArgExpr::Expr(expr),
            operator: ast::FunctionArgOperator::RightArrow,
        } if name.quote_style.is_none() => Ok((Some(&name.value), expr)),
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr {
            kind:
                ast::ExprKind::BinaryOp {
                    left,
                    op: ast::BinaryOperator::Eq,
                    right,
                },
            ..
        })) => {
            if let ast::ExprKind::Identifier(name) = &left.kind
                && name.quote_style.is_none()
            {
                return Ok((Some(&name.value), right));
            }
            exn::bail!(SqlError::invalid_sql(
                "Expected a sample scan option name before '='"
            ));
        }
        ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(expr)) => Ok((None, expr)),
        _ => exn::bail!(SqlError::invalid_sql("Invalid sample scan argument")),
    }
}

fn scan_number_arg(expr: &ast::Expr, key: &str) -> exn::Result<String, SqlError> {
    let (expr, negative) = match &expr.kind {
        ast::ExprKind::UnaryOp {
            op: ast::UnaryOperator::Plus,
            expr,
        } => (expr.as_ref(), false),
        ast::ExprKind::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr,
        } => (expr.as_ref(), true),
        _ => (expr, false),
    };
    if let ast::ExprKind::Value(value) = &expr.kind
        && let ast::Value::Number(n) = &value.value
    {
        return Ok(if negative { format!("-{n}") } else { n.clone() });
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Expected a numeric literal for sample {key}"
    )));
}

fn scan_component(value: &str, key: &str) -> exn::Result<String, SqlError> {
    if value.is_empty() || !identifier_component(value) {
        exn::bail!(SqlError::invalid_sql(format!("Invalid sample {key} name")));
    }
    Ok(value.to_ascii_lowercase())
}

fn identifier_component(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

fn parse_scale_factor(raw: &str) -> exn::Result<f64, SqlError> {
    raw.parse::<f64>()
        .ok()
        .filter(|value| (0.0..=1000.0).contains(value))
        .map(|value| if value == 0.0 { 0.0 } else { value })
        .ok_or_else(|| {
            SqlError::invalid_sql("Sample scale factor must be finite and between 0 and 1000")
                .into()
        })
}

fn parse_seed(raw: &str) -> exn::Result<u64, SqlError> {
    raw.parse::<u64>()
        .map_err(|_| SqlError::invalid_sql("Sample seed must be an unsigned 64-bit integer").into())
}

fn number_value<'a>(value: &'a OptionValue, key: &str) -> exn::Result<&'a str, SqlError> {
    if let OptionValue::Scalar(OptionAtom::Number(n)) = value {
        return Ok(n);
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Expected a numeric literal for {key}"
    )))
}

fn bool_value(value: &OptionValue, key: &str) -> exn::Result<bool, SqlError> {
    if let OptionValue::Scalar(OptionAtom::Identifier(id)) = value
        && id.quote_style.is_none()
    {
        if id.value.eq_ignore_ascii_case("true") {
            return Ok(true);
        }
        if id.value.eq_ignore_ascii_case("false") {
            return Ok(false);
        }
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Expected TRUE or FALSE for {key}"
    )))
}

fn atom_text<'a>(atom: &'a OptionAtom, key: &str) -> exn::Result<&'a str, SqlError> {
    match atom {
        OptionAtom::String(s, _) => Ok(s),
        OptionAtom::Identifier(id) => Ok(&id.value),
        _ => Err(SqlError::invalid_sql(format!("Expected a name or string for {key}")).into()),
    }
}

fn text_value(value: &OptionValue, key: &str) -> exn::Result<String, SqlError> {
    if let OptionValue::Scalar(a) = value {
        return Ok(atom_text(a, key)?.to_owned());
    }
    exn::bail!(SqlError::invalid_sql(format!(
        "Expected a name or string for {key}"
    )))
}

fn name_option(value: &OptionValue, key: &str, allow_empty: bool) -> exn::Result<String, SqlError> {
    let name = text_value(value, key)?;
    if (!allow_empty && name.is_empty()) || !identifier_component(&name) {
        exn::bail!(SqlError::invalid_sql(format!("Invalid sample {key} name")));
    }
    Ok(name)
}

fn qualifier_option(value: &OptionValue, key: &str) -> exn::Result<String, SqlError> {
    let mut name = name_option(value, key, false)?;
    if matches!(value, OptionValue::Scalar(OptionAtom::Identifier(id)) if id.quote_style.is_none())
    {
        name.make_ascii_lowercase();
    }
    Ok(name)
}

fn parse_tables(value: &OptionValue) -> exn::Result<Vec<String>, SqlError> {
    let mut tables = match value {
        OptionValue::Scalar(OptionAtom::String(s, _)) => s
            .split(',')
            .map(|n| scan_component(n.trim(), "table"))
            .collect::<exn::Result<Vec<_>, _>>()?,
        OptionValue::List(items) => items
            .iter()
            .map(|a| scan_component(atom_text(a, "table")?, "table"))
            .collect::<exn::Result<Vec<_>, _>>()?,
        OptionValue::Scalar(a) => vec![scan_component(atom_text(a, "table")?, "table")?],
        OptionValue::Flag => Vec::new(),
    };
    if tables.is_empty() {
        exn::bail!(SqlError::invalid_sql("Sample table list cannot be empty"));
    }
    let mut seen = HashSet::new();
    tables.retain(|table| seen.insert(table.clone()));
    Ok(tables)
}

fn canonical_option(key: &str) -> &str {
    match key {
        "scale_factor" => "sf",
        "temporary" => "temp",
        "table" => "tables",
        "database" => "catalog",
        _ => key,
    }
}

fn parse_load_spec(
    dataset: String,
    options: &[SampleArgument],
) -> exn::Result<SampleLoadSpec, SqlError> {
    let mut scale_factor = None;
    let mut seed = None;
    let mut overwrite = false;
    let mut if_not_exists = false;
    let mut temporary = false;
    let mut prefix = None;
    let mut suffix = None;
    let mut tables = None;
    let mut format = None;
    let mut location = None;
    let mut catalog = None;
    let mut schema = None;
    let mut seen = HashSet::new();
    for (index, option) in options.iter().enumerate() {
        let mut apply = || -> exn::Result<(), SqlError> {
            let option_name = match &option.name {
                Some(name) => name.to_ascii_lowercase(),
                None if index == 0 => "sf".to_owned(),
                None => exn::bail!(SqlError::invalid_sql(
                    "Expected a sample load option in the form name = value"
                )),
            };
            let value = &option.value;
            let key = canonical_option(&option_name);
            if !seen.insert(key.to_owned()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate sample load option '{key}'"
                )));
            }
            match key {
                "sf" => scale_factor = Some(parse_scale_factor(number_value(value, key)?)?),
                "seed" => seed = Some(parse_seed(number_value(value, key)?)?),
                "overwrite" => overwrite = bool_value(value, key)?,
                "if_not_exists" => if_not_exists = bool_value(value, key)?,
                "temp" => temporary = bool_value(value, key)?,
                "prefix" => prefix = Some(name_option(value, key, true)?),
                "suffix" => suffix = Some(name_option(value, key, true)?),
                "tables" => tables = Some(parse_tables(value)?),
                "format" => {
                    let raw = text_value(value, key)?;
                    let parsed = if raw.trim().eq_ignore_ascii_case("temp") {
                        SinkFormat::Memory
                    } else {
                        SinkFormat::from_str_or_custom(&raw).map_err(SqlError::from)?
                    };
                    if matches!(parsed, SinkFormat::Csv | SinkFormat::Jsonl) {
                        exn::bail!(SqlError::invalid_sql("Unsupported sample load format"));
                    }
                    format = Some(parsed);
                }
                "location" => match value {
                    OptionValue::Scalar(OptionAtom::String(s, _)) if !s.trim().is_empty() => {
                        location = Some(s.clone());
                    }
                    _ => exn::bail!(SqlError::invalid_sql(
                        "LOCATION requires a nonempty string literal"
                    )),
                },
                "catalog" => catalog = Some(qualifier_option(value, key)?),
                "schema" => schema = Some(qualifier_option(value, key)?),
                _ => exn::bail!(SqlError::invalid_sql(format!(
                    "Unknown sample load option '{key}'"
                ))),
            }
            Ok(())
        };
        apply().map_err(|e| {
            let mut err = (*e).clone();
            err.span = Some(crate::syntax::from_parser_span(option.span));
            e.raise(err)
        })?;
    }
    let conflict = match (overwrite, if_not_exists) {
        (true, true) => exn::bail!(SqlError::invalid_sql(
            "Sample load cannot combine overwrite and if_not_exists"
        )),
        (true, false) => CreateConflict::Replace,
        (false, true) => CreateConflict::Ignore,
        (false, false) => CreateConflict::Error,
    };
    let uses_memory = format == Some(SinkFormat::Memory);
    if uses_memory && seen.contains("temp") && !temporary {
        exn::bail!(SqlError::invalid_sql(
            "TEMP = FALSE cannot be combined with a memory format"
        ));
    }
    if (temporary || uses_memory) && location.is_some() {
        exn::bail!(SqlError::invalid_sql(
            "A temporary sample load cannot specify a location"
        ));
    }
    if temporary
        && format
            .as_ref()
            .is_some_and(|fmt| *fmt != SinkFormat::Memory)
    {
        exn::bail!(SqlError::invalid_sql(
            "A temporary sample load cannot use a durable format"
        ));
    }
    let destination = if temporary || uses_memory {
        SampleDestination::Temporary
    } else {
        SampleDestination::Durable { format, location }
    };
    Ok(SampleLoadSpec {
        dataset,
        scale_factor,
        seed,
        conflict,
        destination,
        prefix,
        suffix,
        tables,
        catalog,
        schema,
    })
}
