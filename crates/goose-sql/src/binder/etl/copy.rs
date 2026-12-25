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

use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableScanSpec;

use super::dml::InsertColumns;
use super::lookup_catalog_name;
use super::options::EtlOptionBuilder;
use crate::binder::ScanFileFormat;
use crate::binder::SqlBinder;
use crate::binder::SqlStatement;
use crate::binder::TableFunctionSpec;
use crate::binder::expr::object_name_str;
use crate::binder::scan::custom_format_spec;
use crate::binder::scan::supports_bool_file_option;
use crate::binder::scan::validate_sample_size;
use crate::binder::scan::validate_single_byte_option;
use crate::binder::scope::fold_unquoted_parts;
use crate::error::SqlError;
use crate::syntax::ast::CopySource;
use crate::syntax::ast::OptionAtom;
use crate::syntax::ast::OptionValue;
use crate::syntax::ast::ParsedCopy;
use crate::syntax::ast::ParsedCopyFrom;

fn copy_location(
    (path, span): (String, goose_parser::SourceSpan),
) -> exn::Result<String, SqlError> {
    if path.trim().is_empty() {
        exn::bail!(SqlError::invalid_sql("COPY path cannot be empty").with_span(span));
    }
    Ok(path)
}

impl SqlBinder<'_> {
    fn schema_for_etl(
        &self,
        name: &str,
        folded: &str,
    ) -> exn::Result<Option<(String, Schema)>, SqlError> {
        lookup_catalog_name(name, folded, |candidate| {
            self.provider.table_schema_checked(candidate)
        })
    }

    pub(in crate::binder) fn bind_copy(
        &mut self,
        copy: ParsedCopy,
    ) -> exn::Result<SqlStatement, SqlError> {
        let ParsedCopy {
            source,
            target_path,
            options: raw_options,
        } = copy;
        let target_path = copy_location(target_path)?;
        let inferred = SinkFormat::infer_from_path(&target_path);
        let mut options = EtlOptionBuilder::new(
            inferred.clone().unwrap_or(SinkFormat::Parquet),
            false,
            if inferred == Some(SinkFormat::Goose) {
                SinkWriteMode::ErrorIfExists
            } else {
                SinkWriteMode::Overwrite
            },
        );
        options.apply(raw_options, "COPY")?;
        if inferred.is_none() && !options.format_explicit {
            exn::bail!(SqlError::invalid_sql(format!(
                "Cannot infer COPY output format from '{target_path}'; specify FORMAT <fmt> (e.g. FORMAT parquet, csv, jsonl, iceberg, or goose)"
            )));
        }
        options.finish_format_options("COPY")?;
        if options.format == SinkFormat::Memory {
            exn::bail!(SqlError::invalid_sql(
                "COPY requires a persistent output format. Use CREATE TEMP TABLE AS for memory"
            ));
        }
        options
            .format
            .validate_persistent_target(&target_path, !options.partition_by.is_empty())
            .map_err(SqlError::from)?;
        self.validate_registered_format(&options.format)?;
        let input = match source {
            CopySource::Query(query) => self.bind_query(&query)?,
            CopySource::Table(id) => {
                let name = object_name_str(&id);
                let folded = fold_unquoted_parts(&id);
                let (table, schema) = self.schema_for_etl(&name, &folded)?.ok_or_else(|| {
                    SqlError::table_not_found(self.provider.missing_table_message(&name))
                })?;
                LogicalPlan::TableScan(TableScanSpec::new(table, schema.with_global_ids()))
            }
        };
        options.resolve_columns(&input.schema())?;
        let partition_by = options.bind_partitions(&input.schema(), true)?;

        Ok(SqlStatement::Sink {
            input,
            spec: Box::new(SinkSpec {
                target_path,
                table_name: None,
                format: options.format,
                write_mode: options.write_mode,
                partition_by,
                options: options.options,
            }),
        })
    }

    pub(in crate::binder) fn bind_copy_from(
        &self,
        copy: ParsedCopyFrom,
    ) -> exn::Result<SqlStatement, SqlError> {
        let location = copy_location(copy.location)?;
        let mut raw_options: Vec<(String, OptionValue, goose_parser::SourceSpan)> =
            Vec::with_capacity(copy.options.len());
        let mut seen = HashSet::new();
        let mut format_opt: Option<String> = None;
        let mut write_mode = SinkWriteMode::Append;
        let mut by_position = false;

        for opt in copy.options {
            let key = opt.key_text().to_ascii_lowercase();
            let span = opt.span;
            if matches!(key.as_str(), "mode" | "write_mode") {
                exn::bail!(
                    SqlError::invalid_sql(format!(
                        "Unsupported COPY FROM option '{key}'; use 'overwrite'"
                    ))
                    .with_span(span)
                );
            }
            if matches!(key.as_str(), "delim" | "sep") {
                exn::bail!(
                    SqlError::invalid_sql(format!(
                        "Unsupported COPY FROM option '{key}'; use 'delimiter'"
                    ))
                    .with_span(span)
                );
            }
            let dedup_key = if key == "null" {
                "nullstr".to_owned()
            } else {
                key.clone()
            };
            if !seen.insert(dedup_key) {
                exn::bail!(
                    SqlError::invalid_sql(format!("Duplicate COPY FROM option '{key}'"))
                        .with_span(span)
                );
            }
            match key.as_str() {
                "by" => {
                    if !matches!(opt.value, OptionValue::Scalar(OptionAtom::Identifier(id)) if id.value.eq_ignore_ascii_case("position"))
                    {
                        exn::bail!(
                            SqlError::invalid_sql("Expected COPY FROM option BY POSITION")
                                .with_span(span)
                        );
                    }
                    by_position = true;
                }
                "format" => {
                    let OptionValue::Scalar(value) = opt.value else {
                        exn::bail!(
                            SqlError::invalid_sql("COPY FROM FORMAT requires a scalar value")
                                .with_span(span)
                        );
                    };
                    format_opt = Some(value.into_text());
                }
                "overwrite" => {
                    write_mode = match opt.value {
                        OptionValue::Flag => SinkWriteMode::Overwrite,
                        OptionValue::Scalar(value) => {
                            match value.into_text().trim().to_ascii_lowercase().as_str() {
                                "true" | "1" => SinkWriteMode::Overwrite,
                                "false" | "0" => SinkWriteMode::Append,
                                _ => exn::bail!(
                                    SqlError::invalid_sql("OVERWRITE expects true or false")
                                        .with_span(span)
                                ),
                            }
                        }
                        OptionValue::List(_) => exn::bail!(
                            SqlError::invalid_sql("OVERWRITE expects true or false")
                                .with_span(span)
                        ),
                    };
                }
                _ => raw_options.push((key, opt.value, span)),
            }
        }

        let inferred = format_opt
            .as_deref()
            .map(|s| s.trim().to_ascii_lowercase())
            .or_else(|| {
                ScanFileFormat::infer_from_location(&location).map(|fmt| fmt.as_str().to_owned())
            })
            .ok_or_else(|| {
                SqlError::invalid_sql(
                    "COPY FROM could not infer file format from path; specify FORMAT ('parquet', 'csv', 'tsv', 'jsonl', 'avro', 'goose', or a registered format)",
                )
            })?;

        let table_name = self.resolve_table_reference(&copy.name)?;
        let target = self.resolve_insert_target(&table_name)?;
        self.provider.validate_source_read()?;

        let spec = if self.provider.has_custom_format(&inferred) {
            let mut custom_options = BTreeMap::new();
            for (key, value, span) in raw_options {
                let OptionValue::Scalar(atom) = value else {
                    exn::bail!(
                        SqlError::invalid_sql(
                            "COPY FROM options require a name and a scalar value"
                        )
                        .with_span(span)
                    );
                };
                custom_options.insert(key, atom.into_text());
            }
            custom_format_spec(&inferred, &location, custom_options)?
        } else {
            let format = ScanFileFormat::parse_copy_from(&inferred).ok_or_else(|| {
                SqlError::invalid_sql(format!("Unsupported COPY FROM format '{inferred}'"))
            })?;
            let mut file_options = Vec::new();
            let mut all_varchar = false;
            for (key, value, span) in raw_options {
                let canonical = if key == "null" {
                    "nullstr"
                } else {
                    key.as_str()
                };
                match (format, canonical) {
                    (fmt, "delimiter" | "quote" | "escape") if fmt.is_delimited() => {
                        let OptionValue::Scalar(atom) = value else {
                            exn::bail!(
                                SqlError::invalid_sql(format!(
                                    "'{canonical}' requires a single-byte string"
                                ))
                                .with_span(span)
                            );
                        };
                        let decoded = validate_single_byte_option(canonical, &atom.into_text())
                            .map_err(|e| SqlError::at_span(e, span))?;
                        file_options.push((canonical.to_owned(), decoded));
                    }
                    (fmt, "sample_size") if fmt.is_delimited() => {
                        let OptionValue::Scalar(atom) = value else {
                            exn::bail!(
                                SqlError::invalid_sql("sample_size requires a positive integer")
                                    .with_span(span)
                            );
                        };
                        let count = atom.into_text().trim().parse::<i64>().map_err(|_| {
                            SqlError::invalid_sql("sample_size requires a positive integer")
                                .with_span(span)
                        })?;
                        let formatted =
                            validate_sample_size(count).map_err(|e| SqlError::at_span(e, span))?;
                        file_options.push((canonical.to_owned(), formatted));
                    }
                    (fmt, k) if supports_bool_file_option(fmt, k) => {
                        let flag = match value {
                            OptionValue::Flag => true,
                            OptionValue::Scalar(atom) => {
                                match atom.into_text().trim().to_ascii_lowercase().as_str() {
                                    "true" | "1" => true,
                                    "false" | "0" => false,
                                    _ => exn::bail!(
                                        SqlError::invalid_sql(format!("'{k}' requires a boolean"))
                                            .with_span(span)
                                    ),
                                }
                            }
                            OptionValue::List(_) => exn::bail!(
                                SqlError::invalid_sql(format!("'{k}' requires a boolean"))
                                    .with_span(span)
                            ),
                        };
                        if k == "header" && !flag {
                            by_position = true;
                        }
                        if k == "all_varchar" {
                            all_varchar = flag;
                        }
                        file_options.push((k.to_owned(), flag.to_string()));
                    }
                    (fmt, "nullstr") if fmt.is_delimited() => match value {
                        OptionValue::Scalar(atom) => {
                            file_options.push((canonical.to_owned(), atom.into_text()));
                        }
                        OptionValue::List(atoms) => {
                            for atom in atoms {
                                file_options.push((canonical.to_owned(), atom.into_text()));
                            }
                        }
                        OptionValue::Flag => exn::bail!(
                            SqlError::invalid_sql("'nullstr' requires a string value")
                                .with_span(span)
                        ),
                    },
                    _ => exn::bail!(
                        SqlError::invalid_sql(format!(
                            "Unsupported COPY FROM ({format}) option '{key}'"
                        ))
                        .with_span(span)
                    ),
                }
            }
            if format.is_delimited()
                && !all_varchar
                && let Some(target_schema) = self.provider.table_schema_checked(&table_name)?
            {
                if by_position {
                    for field in &target_schema.fields {
                        file_options
                            .push(("column_type_pos".to_owned(), field.data_type.to_string()));
                    }
                } else {
                    for field in &target_schema.fields {
                        file_options.push((
                            "column_type_hint".to_owned(),
                            format!("{}={}", field.name, field.data_type),
                        ));
                    }
                }
            }
            TableFunctionSpec::File {
                format,
                location,
                time_travel: None,
                options: file_options,
            }
        };

        let resolved = self
            .provider
            .resolve_table_function(&spec)?
            .ok_or_else(|| SqlError::table_not_found("Could not resolve COPY FROM source"))?;
        let input = LogicalPlan::TableScan(TableScanSpec::new(
            resolved.table_name,
            resolved.schema.with_global_ids(),
        ));
        let columns = if by_position {
            InsertColumns::List(&[])
        } else {
            InsertColumns::ByName("COPY FROM")
        };
        self.plan_insert_into(table_name, target, input, columns, write_mode)
    }
}
