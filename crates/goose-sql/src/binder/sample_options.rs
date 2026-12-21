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

use goose_ir::SinkFormat;

use crate::SqlError;
use crate::syntax::ddl::OptionAtom;
use crate::syntax::ddl::OptionValue;
use crate::syntax::sample::SampleArgument;
use crate::syntax::sample::SampleCall;
use crate::syntax::sample::SampleProcedure;
#[derive(Debug, Clone)]
pub struct SampleLoadSpec {
    pub dataset: String,
    pub scale_factor: Option<f64>,
    pub seed: Option<u64>,
    pub overwrite: bool,
    pub if_not_exists: bool,
    pub temporary: bool,
    pub prefix: Option<String>,
    pub suffix: Option<String>,
    pub tables: Option<Vec<String>>,
    pub format: Option<SinkFormat>,
    pub location: Option<String>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
}

#[derive(Debug)]
pub(super) enum BoundSampleCall {
    Load(Box<SampleLoadSpec>),
    Query(SampleQueryCall),
}

#[derive(Debug)]
pub(crate) struct SampleQueryCall {
    pub(crate) dataset: String,
    pub(crate) query_nr: i32,
}

pub(super) fn bind_sample_call(call: &SampleCall) -> exn::Result<BoundSampleCall, SqlError> {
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
pub(crate) fn scan_component(value: &str, key: &str) -> exn::Result<String, SqlError> {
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

pub(crate) fn parse_scale_factor(raw: &str) -> exn::Result<f64, SqlError> {
    raw.parse::<f64>()
        .ok()
        .filter(|value| (0.0..=1000.0).contains(value))
        .map(|value| if value == 0.0 { 0.0 } else { value })
        .ok_or_else(|| {
            SqlError::invalid_sql("Sample scale factor must be finite and between 0 and 1000")
                .into()
        })
}

pub(crate) fn parse_seed(raw: &str) -> exn::Result<u64, SqlError> {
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
    if matches!(value,OptionValue::Scalar(OptionAtom::Identifier(id)) if id.quote_style.is_none()) {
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
pub(crate) fn canonical_option(key: &str) -> &str {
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
    let mut spec = SampleLoadSpec {
        dataset,
        scale_factor: None,
        seed: None,
        overwrite: false,
        if_not_exists: false,
        temporary: false,
        prefix: None,
        suffix: None,
        tables: None,
        format: None,
        location: None,
        catalog: None,
        schema: None,
    };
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
                "sf" => spec.scale_factor = Some(parse_scale_factor(number_value(value, key)?)?),
                "seed" => spec.seed = Some(parse_seed(number_value(value, key)?)?),
                "overwrite" => spec.overwrite = bool_value(value, key)?,
                "if_not_exists" => spec.if_not_exists = bool_value(value, key)?,
                "temp" => spec.temporary = bool_value(value, key)?,
                "prefix" => spec.prefix = Some(name_option(value, key, true)?),
                "suffix" => spec.suffix = Some(name_option(value, key, true)?),
                "tables" => spec.tables = Some(parse_tables(value)?),
                "format" => {
                    let format = text_value(value, key)?;
                    let format = if format.trim().eq_ignore_ascii_case("temp") {
                        SinkFormat::Memory
                    } else {
                        SinkFormat::from_str_or_custom(&format).map_err(SqlError::from)?
                    };
                    if matches!(format, SinkFormat::Csv | SinkFormat::Jsonl) {
                        exn::bail!(SqlError::invalid_sql("Unsupported sample load format"));
                    }
                    spec.format = Some(format);
                }
                "location" => match value {
                    OptionValue::Scalar(OptionAtom::String(s, _)) if !s.trim().is_empty() => {
                        spec.location = Some(s.clone());
                    }
                    _ => exn::bail!(SqlError::invalid_sql(
                        "LOCATION requires a nonempty string literal"
                    )),
                },
                "catalog" => spec.catalog = Some(qualifier_option(value, key)?),
                "schema" => spec.schema = Some(qualifier_option(value, key)?),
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
    if spec.overwrite && spec.if_not_exists {
        exn::bail!(SqlError::invalid_sql(
            "Sample load cannot combine overwrite and if_not_exists"
        ));
    }
    let uses_memory = spec.format == Some(SinkFormat::Memory);
    if uses_memory && seen.contains("temp") && !spec.temporary {
        exn::bail!(SqlError::invalid_sql(
            "TEMP = FALSE cannot be combined with a memory format"
        ));
    }
    if (spec.temporary || uses_memory) && spec.location.is_some() {
        exn::bail!(SqlError::invalid_sql(
            "A temporary sample load cannot specify a location"
        ));
    }
    if spec.temporary
        && spec
            .format
            .as_ref()
            .is_some_and(|format| *format != SinkFormat::Memory)
    {
        exn::bail!(SqlError::invalid_sql(
            "A temporary sample load cannot use a durable format"
        ));
    }
    Ok(spec)
}
