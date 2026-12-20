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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;

use super::SampleCatalogKind;
use super::SqlBinder;
use super::SqlStatement;
use super::TableFunctionSpec;
use super::sample_options::BoundSampleCall;
use super::sample_options::canonical_option;
use super::sample_options::parse_scale_factor;
use super::sample_options::parse_seed;
use super::sample_options::scan_component;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::sample::SampleCall;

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
    pub(super) fn bind_sample_call(
        &mut self,
        call: SampleCall,
    ) -> exn::Result<SqlStatement, SqlError> {
        match super::sample_options::bind_sample_call(&call)? {
            BoundSampleCall::Load(spec) => {
                if let Some(format) = &spec.format {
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
                    .any(|word| super::first_word(sql).eq_ignore_ascii_case(word))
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

pub(super) fn is_sample_table_function(name: &str) -> bool {
    matches!(name, "sample" | "sample_datasets" | "sample_queries")
}

fn sample_string_arg(arg: &ast::FunctionArg, key: &str) -> exn::Result<String, SqlError> {
    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(ast::Expr {
        kind: ast::ExprKind::Value(value),
        ..
    })) = arg
        && let ast::Value::SingleQuotedString(name) = &value.value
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
            operator: ast::FunctionArgOperator::Equals | ast::FunctionArgOperator::RightArrow,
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

pub(super) fn bind_sample_table_function(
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
