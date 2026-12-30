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

use goose_ir::CsvSinkOptions;
use goose_ir::Field;
use goose_ir::IcebergDataFormat;
use goose_ir::ParquetEncoderProfile;
use goose_ir::PartitionConfig;
use goose_ir::PartitionTransform;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkOptions;
use goose_ir::SinkWriteMode;
use goose_ir::plan::IcebergTemporalType;
use goose_parser::SourceSpan;

use crate::SqlError;
use crate::binder::PropertyNullHandling;
use crate::binder::is_null_option;
use crate::binder::parse_scalar_properties;
use crate::binder::scope::IdentRef;
use crate::syntax::ast;
use crate::syntax::ast::ColumnOverride;
use crate::syntax::ast::ColumnSetting;
use crate::syntax::ast::OptionAtom;
use crate::syntax::ast::OptionValue;
use crate::syntax::ast::PartitionExpr;
use crate::syntax::ast::SqlOption;
use crate::syntax::from_parser_partition_transform;
use crate::syntax::from_parser_span;

#[derive(Debug)]
struct DeferredFormatOption {
    value: String,
    span: SourceSpan,
}

#[derive(Debug)]
pub(crate) struct EtlOptionBuilder {
    pub(crate) column_overrides: Vec<ColumnOverride>,
    pub(crate) format: SinkFormat,
    pub(crate) format_explicit: bool,
    pub(crate) write_mode: SinkWriteMode,
    overwrite_explicit: bool,
    append_explicit: bool,
    pub(crate) location: Option<String>,
    pub(crate) partition_by: Vec<PartitionExpr>,
    pub(crate) partition_span: Option<SourceSpan>,
    pub(crate) options: SinkOptions,
    csv_options: BTreeMap<String, DeferredFormatOption>,
    unknown_options: BTreeMap<String, DeferredFormatOption>,
}

impl EtlOptionBuilder {
    pub(crate) fn new(
        format: SinkFormat,
        format_explicit: bool,
        write_mode: SinkWriteMode,
    ) -> Self {
        Self {
            column_overrides: vec![],
            format,
            format_explicit,
            write_mode,
            overwrite_explicit: false,
            append_explicit: false,
            location: None,
            partition_by: vec![],
            partition_span: None,
            options: SinkOptions::default(),
            csv_options: BTreeMap::new(),
            unknown_options: BTreeMap::new(),
        }
    }

    pub(crate) fn resolve_columns(&mut self, schema: &Schema) -> exn::Result<(), SqlError> {
        if !self.column_overrides.is_empty() && !self.format.supports_column_options() {
            exn::bail!(SqlError::invalid_sql(format!(
                "{} does not support column ENCODING/COMPRESSION",
                self.format
            )));
        }
        for entry in self.column_overrides.drain(..) {
            let value = entry.value.trim().to_ascii_lowercase();
            if entry.column.value.is_empty() || value.is_empty() {
                exn::bail!(
                    SqlError::invalid_sql("Column option name and value must be nonempty")
                        .with_span(entry.span)
                );
            }
            let name = IdentRef::from(&entry.column);
            let mut matches = schema
                .fields
                .iter()
                .filter(|field| name.matches(&field.name));
            let field = matches.next().ok_or_else(|| {
                let mut message = format!("Unknown column '{}' in write options", name.value);
                if let Some(candidate) = goose_parser::suggest_similar(
                    name.value,
                    schema.fields.iter().map(|field| field.name.as_str()),
                ) {
                    message.push_str(&format!(". Did you mean '{candidate}'?"));
                }
                SqlError::invalid_sql(message).with_span(entry.span)
            })?;
            if matches.next().is_some() {
                exn::bail!(SqlError::ambiguous_column(format!(
                    "Ambiguous column '{}' in write options",
                    name.value
                )));
            }
            let opts = self
                .options
                .column_options
                .entry(field.name.clone())
                .or_default();
            let slot = match entry.setting {
                ColumnSetting::Encoding => &mut opts.encoding,
                ColumnSetting::Compression => &mut opts.compression,
            };
            if slot.replace(value).is_some() {
                exn::bail!(
                    SqlError::invalid_sql(format!(
                        "Duplicate column write option for '{}'",
                        field.name
                    ))
                    .with_span(entry.span)
                );
            }
        }
        Ok(())
    }

    pub(crate) fn bind_partitions(
        &mut self,
        schema: &Schema,
        has_query: bool,
    ) -> exn::Result<Vec<String>, SqlError> {
        let first_transform = self
            .partition_by
            .iter()
            .find(|p| from_parser_partition_transform(p.transform) != PartitionTransform::Identity);
        if self.format != SinkFormat::Iceberg
            && let Some(part) = first_transform
        {
            exn::bail!(
                SqlError::invalid_sql("Partition transforms require USING ICEBERG")
                    .with_span(part.span)
            );
        }
        let mut names = Vec::new();
        for part in &self.partition_by {
            let column = &part.column;
            let source = partition_source(column.into(), schema, has_query).map_err(|e| {
                if let Some(span) = column.span {
                    SqlError::at_span(e, span)
                } else {
                    e
                }
            })?;
            let name = &source.name;
            let transform = from_parser_partition_transform(part.transform);
            if self.format == SinkFormat::Iceberg {
                transform.result_type(&source.data_type).map_err(|e| {
                    SqlError::invalid_sql(format!("{e} for column '{name}'")).with_span(part.span)
                })?;
            }
            if first_transform.is_none() {
                if !names.contains(name) {
                    names.push(name.clone());
                }
                continue;
            }
            if self.options.iceberg_temporal_columns.get(name) == Some(&IcebergTemporalType::Time)
                && matches!(transform, PartitionTransform::Truncate(_))
            {
                exn::bail!(
                    SqlError::invalid_sql(format!("Cannot truncate TIME column '{name}'"))
                        .with_span(part.span)
                );
            }
            let partition_field_name = transform.default_field_name(name);
            if transform != PartitionTransform::Identity
                && schema
                    .fields
                    .iter()
                    .any(|field| field.name.eq_ignore_ascii_case(&partition_field_name))
            {
                exn::bail!(
                    SqlError::invalid_sql(format!(
                        "Generated Iceberg partition field '{partition_field_name}' conflicts with a schema column"
                    ))
                    .with_span(part.span)
                );
            }
            let config = PartitionConfig {
                source_col: name.clone(),
                partition_field_name,
                transform,
            };
            let partitions = &mut self.options.iceberg_partitions;
            if partitions
                .iter()
                .any(|p| p.partition_field_name == config.partition_field_name)
            {
                exn::bail!(
                    SqlError::invalid_sql(format!(
                        "Duplicate Iceberg partition field '{}'",
                        config.partition_field_name
                    ))
                    .with_span(part.span)
                );
            }
            partitions.push(config);
        }
        Ok(names)
    }

    fn set_format(&mut self, format: &str) -> exn::Result<(), SqlError> {
        self.format = SinkFormat::from_str_or_custom(format).map_err(SqlError::from)?;
        self.format_explicit = true;
        Ok(())
    }

    fn column_option(
        &mut self,
        ident: ast::Ident,
        setting: ColumnSetting,
        raw: &str,
        span: SourceSpan,
    ) -> exn::Result<(), SqlError> {
        if ident.value.is_empty() || raw.trim().is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "Column option name and value must be nonempty"
            ));
        }
        self.column_overrides.push(ColumnOverride {
            column: ident,
            setting,
            value: raw.to_owned(),
            span,
        });
        Ok(())
    }

    fn apply_scalar(
        &mut self,
        key: &str,
        raw: &str,
        ctx_name: &str,
        span: SourceSpan,
    ) -> exn::Result<(), SqlError> {
        if let Some((prefix, column)) = key.split_once('.')
            && let Some(setting) = column_setting(prefix)
        {
            let ident = if let Some(quoted) = column.strip_prefix('"') {
                let inner = quoted
                    .strip_suffix('"')
                    .ok_or_else(|| SqlError::invalid_sql("Unclosed quoted column option name"))?;
                let value = inner.replace("\"\"", "\"");
                if value.replace('"', "\"\"") != inner {
                    exn::bail!(SqlError::invalid_sql("Invalid quoted column option name"));
                }
                ast::Ident::with_quote('"', value)
            } else {
                ast::Ident::new(column)
            };
            return self.column_option(ident, setting, raw, span);
        }
        if let Some((prefix, prop_key)) = key.split_once('.')
            && (prefix.eq_ignore_ascii_case("commit") || prefix.eq_ignore_ascii_case("summary"))
        {
            SinkOptions::validate_commit_property_entry(prop_key, raw).map_err(SqlError::from)?;
            if prop_key == SinkOptions::IDEMPOTENCY_KEY {
                self.options.idempotency_key = Some(raw.into());
            }
            if self
                .options
                .commit_properties
                .insert(prop_key.to_owned(), raw.to_owned())
                .is_some()
            {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate {ctx_name} commit property option '{}.{prop_key}'",
                    prefix.to_ascii_lowercase()
                )));
            }
            return Ok(());
        }
        let folded = key.to_ascii_lowercase();
        if let Some(canonical) = removed_legacy_option_replacement(&folded) {
            exn::bail!(
                SqlError::invalid_sql(format!(
                    "Unsupported {ctx_name} option '{folded}'; use '{canonical}'"
                ))
                .with_span(span)
            );
        }
        match folded.as_str() {
            "" => exn::bail!(SqlError::invalid_sql(format!(
                "Empty {ctx_name} option name"
            ))),
            "format" => self.set_format(raw)?,
            "table" if ctx_name == "COPY" => exn::bail!(SqlError::invalid_sql(
                "Single .goose files contain one table; TABLE option is unsupported. Write separate .goose files per table"
            )),
            "profile" | "encoder_profile" => {
                self.options.profile =
                    ParquetEncoderProfile::from_str_name(raw).map_err(SqlError::from)?;
            }
            "overwrite" => {
                if self.append_explicit {
                    exn::bail!(
                        SqlError::invalid_sql("Cannot combine APPEND and OVERWRITE options")
                            .with_span(span)
                    );
                }
                self.overwrite_explicit = true;
                self.write_mode = match raw.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" => SinkWriteMode::Overwrite,
                    "false" | "0" => SinkWriteMode::ErrorIfExists,
                    _ => exn::bail!(SqlError::invalid_sql("OVERWRITE expects true or false")),
                };
            }
            "append" => {
                if ctx_name != "COPY" {
                    exn::bail!(
                        SqlError::invalid_sql("Option 'append' is only supported for COPY TO")
                            .with_span(span)
                    );
                }
                if self.overwrite_explicit {
                    exn::bail!(
                        SqlError::invalid_sql("Cannot combine APPEND and OVERWRITE options")
                            .with_span(span)
                    );
                }
                self.append_explicit = true;
                match raw.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" => self.write_mode = SinkWriteMode::Append,
                    "false" | "0" => {}
                    _ => exn::bail!(SqlError::invalid_sql("APPEND expects true or false")),
                }
            }
            "location" | "path" => {
                if raw.trim().is_empty() {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "{ctx_name} location cannot be empty"
                    )));
                }
                self.location = Some(raw.to_string());
            }
            "row_group_size" => {
                self.options.target_row_group_bytes = Some(parse_positive_byte_size_str(raw, key)?);
            }
            "target_column_chunk_bytes" => {
                self.options.target_column_chunk_bytes =
                    Some(parse_positive_u64_str(raw, "target_column_chunk_bytes")?);
            }
            "max_file_size" => {
                self.options.max_file_size_bytes = Some(parse_positive_byte_size_str(raw, key)?);
            }
            "row_group_rows" => {
                self.options.row_group_rows = Some(
                    usize::try_from(parse_positive_u64_str(raw, key)?).map_err(|_| {
                        SqlError::invalid_sql(format!(
                            "Option '{key}' exceeds addressable row count"
                        ))
                    })?,
                );
            }
            "page_rows" => {
                self.options.page_rows = Some(
                    usize::try_from(parse_positive_u64_str(raw, key)?).map_err(|_| {
                        SqlError::invalid_sql(format!(
                            "Option '{key}' exceeds addressable row count"
                        ))
                    })?,
                );
            }
            "encoding" => {
                exn::bail!(SqlError::invalid_sql(
                    "Table-level 'encoding' is not supported; specify ENCODING per column in CREATE TABLE or via 'encoding.<column>'"
                ));
            }
            "compression" => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    exn::bail!(SqlError::invalid_sql(
                        "Option 'compression' cannot be empty"
                    ));
                }
                self.options.compression = Some(trimmed.to_ascii_lowercase());
            }
            "format_version" => {
                let v = parse_positive_u64_str(raw, key)?;
                self.options.format_version =
                    Some(SinkOptions::validate_iceberg_format_version(v).map_err(SqlError::from)?);
            }
            "write.format.default" | "data_format" | "iceberg_data_format" => {
                self.options.iceberg_data_format =
                    Some(IcebergDataFormat::from_str_name(raw).map_err(SqlError::from)?);
            }
            "expected_version" | "expected_snapshot_id" => {
                let trimmed = raw.trim();
                let expected = if trimmed.eq_ignore_ascii_case("null")
                    || (ctx_name != "INSERT" && trimmed.eq_ignore_ascii_case("none"))
                {
                    goose_ir::CommitPrecondition::RequireEmpty
                } else {
                    let id = trimmed.parse::<i64>().map_err(|e| {
                        SqlError::invalid_sql(format!(
                            "Invalid integer for option '{key}': '{raw}' ({e})"
                        ))
                    })?;
                    if id < 0 {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Option '{key}' must be >= 0 or NULL"
                        )));
                    }
                    goose_ir::CommitPrecondition::RequireVersion(id)
                };
                self.options.expected_version = expected;
            }
            "delimiter" | "header" | "quote" => {
                self.csv_options.insert(
                    folded,
                    DeferredFormatOption {
                        value: raw.to_owned(),
                        span,
                    },
                );
            }
            other => {
                if self
                    .unknown_options
                    .insert(
                        other.to_owned(),
                        DeferredFormatOption {
                            value: raw.to_owned(),
                            span,
                        },
                    )
                    .is_some()
                {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Duplicate {ctx_name} option '{other}'"
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn finish_format_options(&mut self, context: &str) -> exn::Result<(), SqlError> {
        self.finish_format_options_for_table(None, context)
    }

    pub(crate) fn finish_format_options_for_table(
        &mut self,
        table_name: Option<&str>,
        context: &str,
    ) -> exn::Result<(), SqlError> {
        if self.format.custom_driver().is_some() {
            self.options.format_options.extend(
                std::mem::take(&mut self.csv_options)
                    .into_iter()
                    .chain(std::mem::take(&mut self.unknown_options))
                    .map(|(k, entry)| (k, entry.value)),
            );
        } else {
            let csv_options = std::mem::take(&mut self.csv_options);
            if self.format == SinkFormat::Csv {
                for (key, entry) in csv_options {
                    let parsed = match key.as_str() {
                        "delimiter" => CsvSinkOptions::parse_delimiter(&entry.value)
                            .map(|byte| self.options.csv.delimiter = byte),
                        "quote" => CsvSinkOptions::parse_quote(&entry.value)
                            .map(|byte| self.options.csv.quote = byte),
                        "header" => CsvSinkOptions::parse_header(&entry.value)
                            .map(|flag| self.options.csv.header = flag),
                        _ => unreachable!("csv_options only records delimiter, quote, and header"),
                    };
                    if let Err(err) = parsed {
                        exn::bail!(SqlError::from(err).with_span(entry.span));
                    }
                }
                self.options.csv.validate().map_err(SqlError::from)?;
            } else if let Some((name, entry)) = csv_options.first_key_value() {
                exn::bail!(
                    SqlError::invalid_sql(format!("Option '{name}' requires FORMAT CSV"))
                        .with_span(entry.span)
                );
            }
            if let Some((name, entry)) = self.unknown_options.first_key_value() {
                exn::bail!(
                    SqlError::invalid_sql(format!("Unsupported {context} option '{name}'"))
                        .with_span(entry.span)
                );
            }
        }
        if matches!(self.format, SinkFormat::Csv | SinkFormat::Jsonl) {
            for (name, supplied) in [
                ("compression", self.options.compression.is_some()),
                (
                    "row_group_size",
                    self.options.target_row_group_bytes.is_some(),
                ),
                ("row_group_rows", self.options.row_group_rows.is_some()),
            ] {
                if supplied {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Option '{name}' is unsupported for text output (FORMAT {})",
                        self.format.as_str()
                    )));
                }
            }
        }
        self.options
            .validate_format_options_for_table(table_name, &self.format)
            .map_err(SqlError::from)?;
        Ok(())
    }

    pub(crate) fn is_sink_option(prop: &SqlOption) -> bool {
        let key = prop.key_text();
        if key == "write.format.default" && is_null_option(&prop.value) {
            return false;
        }
        let folded = key.to_ascii_lowercase();
        option_slot(&key).is_some()
            || removed_legacy_option_replacement(&key).is_some()
            || folded.starts_with("commit.")
            || folded.starts_with("summary.")
            || key
                .split_once('.')
                .is_some_and(|(prefix, _)| column_setting(prefix).is_some())
    }

    pub(crate) fn table_properties(&mut self, props: Vec<SqlOption>) -> exn::Result<(), SqlError> {
        let parsed = parse_scalar_properties(props, "table", PropertyNullHandling::Remove)?;
        for (key, value) in parsed {
            if self.options.table_properties.contains_key(&key) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate table property '{key}'"
                )));
            }
            self.options.table_properties.insert(key, value);
        }
        Ok(())
    }

    pub(crate) fn apply(
        &mut self,
        options: Vec<SqlOption>,
        statement: &str,
    ) -> exn::Result<(), SqlError> {
        let mut assigned = HashSet::new();
        // A format fixed by the statement itself counts as already assigned.
        if self.format_explicit {
            assigned.insert("format");
        }
        if !self.partition_by.is_empty() {
            assigned.insert("partition_by");
        }
        for option in options {
            let key = option.key_text().into_owned();
            if option.member.is_none()
                && let Some(slot) = option_slot(&key)
                && !assigned.insert(slot)
            {
                let mut error = SqlError::invalid_sql(format!(
                    "Duplicate {statement} option '{}'",
                    key.to_ascii_lowercase()
                ));
                let span = if slot == "partition_by"
                    && let Some(p_span) = self.partition_span
                    && option.span.start < p_span.start
                {
                    p_span
                } else {
                    option.span
                };
                error.span = Some(from_parser_span(span));
                exn::bail!(error);
            }
            let binding = (|| {
                if let (Some(member), Some(setting)) = (option.member, column_setting(&option.key))
                {
                    let OptionValue::Scalar(value) = option.value else {
                        exn::bail!(SqlError::invalid_sql(format!(
                            "Option '{key}' expects a scalar value"
                        )));
                    };
                    return self.column_option(member, setting, &value.into_text(), option.span);
                }
                if key.eq_ignore_ascii_case("partition_by") || key.eq_ignore_ascii_case("partition")
                {
                    let before = self.partition_by.len();
                    match option.value {
                        OptionValue::List(values) => {
                            for value in values {
                                self.partition_by.push(partition_identifier(value)?);
                            }
                        }
                        OptionValue::Scalar(OptionAtom::String(value, source)) => {
                            let mut offset = 0;
                            for part in value.split(',') {
                                let name = part.trim();
                                let pos = offset + part.len() - part.trim_start().len();
                                offset += part.len() + 1;
                                if !name.is_empty() {
                                    self.partition_by.push(
                                        ast::Ident {
                                            span: Some(SourceSpan {
                                                start: source.offset(pos),
                                                end: source.offset(pos + name.len()),
                                            }),
                                            ..ast::Ident::new(name)
                                        }
                                        .into(),
                                    );
                                }
                            }
                        }
                        OptionValue::Scalar(value) => {
                            self.partition_by.push(partition_identifier(value)?)
                        }
                        OptionValue::Flag => {
                            exn::bail!(SqlError::invalid_sql("Expected partition columns"))
                        }
                    }
                    if self.partition_by.len() == before {
                        exn::bail!(
                            SqlError::invalid_sql("PARTITION BY requires at least one column")
                                .with_span(option.span)
                        );
                    }
                    return Ok(());
                }
                match option.value {
                    OptionValue::Scalar(value) => {
                        self.apply_scalar(&key, &value.into_text(), statement, option.span)
                    }
                    OptionValue::Flag
                        if key.eq_ignore_ascii_case("overwrite")
                            || key.eq_ignore_ascii_case("append")
                            || key.eq_ignore_ascii_case("header") =>
                    {
                        self.apply_scalar(&key, "true", statement, option.span)
                    }
                    _ => Err(SqlError::invalid_sql(format!(
                        "Option '{key}' expects a scalar value"
                    ))
                    .into()),
                }
            })();
            binding.map_err(|e: exn::Exn<SqlError>| {
                let mut diag = (*e).clone();
                diag.span
                    .get_or_insert_with(|| from_parser_span(option.span));
                e.raise(diag)
            })?;
        }
        Ok(())
    }
}

fn partition_identifier(value: OptionAtom) -> exn::Result<PartitionExpr, SqlError> {
    match value {
        OptionAtom::Identifier(id) => Ok(id.into()),
        OptionAtom::String(name, source) => Ok(ast::Ident {
            span: Some(source.span),
            ..ast::Ident::new(name)
        }
        .into()),
        OptionAtom::Number(_) => {
            Err(SqlError::invalid_sql("Expected a column name in PARTITION_BY").into())
        }
    }
}

pub(crate) fn resolve_partition_col(
    name: IdentRef<'_>,
    fields: &[Field],
) -> exn::Result<Option<usize>, SqlError> {
    let mut matches = fields
        .iter()
        .enumerate()
        .filter(|(_, field)| name.matches(&field.name));
    let matched = matches.next().map(|(index, _)| index);
    if matches.next().is_some() {
        exn::bail!(SqlError::ambiguous_column(format!(
            "Ambiguous PARTITION_BY column '{}'",
            name.value
        )));
    }
    Ok(matched)
}

pub(crate) fn partition_source<'s>(
    name: IdentRef<'_>,
    schema: &'s Schema,
    has_query: bool,
) -> exn::Result<&'s Field, SqlError> {
    let index = resolve_partition_col(name, &schema.fields)?.ok_or_else(|| {
        let avail: Vec<&str> = schema.fields.iter().map(|f| f.name.as_str()).collect();
        let source = if has_query { "query output" } else { "table" };
        let mut message = format!(
            "PARTITION_BY column '{}' not found in {source} schema [{}]",
            name.value,
            avail.join(", ")
        );
        if let Some(candidate) = goose_parser::suggest_similar(name.value, avail.iter().copied()) {
            message.push_str(&format!(". Did you mean '{candidate}'?"));
        }
        SqlError::invalid_sql(message)
    })?;
    Ok(&schema.fields[index])
}

pub(crate) fn normalize_partition_cols<'a>(
    raw: impl IntoIterator<Item = IdentRef<'a>>,
    schema: &Schema,
) -> exn::Result<Vec<String>, SqlError> {
    let mut out = Vec::new();
    for name in raw {
        let matched = partition_source(name, schema, true)?;
        if !out.contains(&matched.name) {
            out.push(matched.name.clone());
        }
    }
    Ok(out)
}

fn column_setting(name: &str) -> Option<ColumnSetting> {
    if name.eq_ignore_ascii_case("encoding") {
        Some(ColumnSetting::Encoding)
    } else if name.eq_ignore_ascii_case("compression") {
        Some(ColumnSetting::Compression)
    } else {
        None
    }
}

/// Names the setting a table-level option assigns, so spellings that share a
/// setting count as one option.
fn option_slot(key: &str) -> Option<&'static str> {
    Some(match key.to_ascii_lowercase().as_str() {
        "format" => "format",
        "table" => "table",
        "profile" | "encoder_profile" => "profile",
        "overwrite" => "overwrite",
        "append" => "append",
        "location" | "path" => "location",
        "row_group_size" => "row_group_size",
        "target_column_chunk_bytes" => "target_column_chunk_bytes",
        "max_file_size" => "max_file_size",
        "row_group_rows" => "row_group_rows",
        "page_rows" => "page_rows",
        "compression" => "compression",
        "format_version" => "format_version",
        "write.format.default" | "data_format" | "iceberg_data_format" => "write.format.default",
        "expected_version" | "expected_snapshot_id" => "expected_version",
        "partition_by" | "partition" => "partition_by",
        "delimiter" => "delimiter",
        "header" => "header",
        "quote" => "quote",
        _ => return None,
    })
}

fn removed_legacy_option_replacement(key: &str) -> Option<&'static str> {
    Some(match key.to_ascii_lowercase().as_str() {
        "iceberg_format_version" | "iceberg_version" => "format_version",
        "max_file_bytes" | "max_file_size_bytes" => "max_file_size",
        "target_row_group_bytes" | "target_stripe_bytes" => "row_group_size",
        "stripe_rows" => "row_group_rows",
        "mode" | "write_mode" => "overwrite",
        "delim" | "sep" => "delimiter",
        _ => return None,
    })
}

fn parse_positive_u64_str(raw: &str, opt_name: &str) -> exn::Result<u64, SqlError> {
    let val = raw.trim().parse::<u64>().map_err(|e| {
        SqlError::invalid_sql(format!(
            "Invalid integer for option '{opt_name}': '{raw}' ({e})"
        ))
    })?;
    if val == 0 {
        exn::bail!(SqlError::invalid_sql(format!(
            "Option '{opt_name}' must be > 0"
        )));
    }
    Ok(val)
}

fn parse_positive_byte_size_str(raw: &str, opt_name: &str) -> exn::Result<u64, SqlError> {
    let val = goose_ir::parse_byte_size(raw).map_err(|e| {
        SqlError::invalid_sql(format!("Invalid byte size for option '{opt_name}': {e}"))
    })?;
    if val == 0 {
        exn::bail!(SqlError::invalid_sql(format!(
            "Option '{opt_name}' must be > 0"
        )));
    }
    Ok(val)
}
