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

use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableScanSpec;
use goose_ir::cast;
use goose_ir::plan::IcebergTemporalType;
use syntax::CopySource;
use syntax::CreateSource;
use syntax::ParsedCopy;
use syntax::ParsedCopyFrom;
use syntax::ParsedCreate;

use super::SinkTableTarget;
use super::SqlBinder;
use super::SqlStatement;
use super::declared_name;
use super::etl_options::EtlOptionBuilder;
use super::etl_options::normalize_partition_cols;
use super::etl_options::partition_source;
use super::etl_options::resolve_partition_col;
use super::expr::bind_data_type;
use super::scan::custom_format_spec;
use super::scope::IdentRef;
use super::scope::ident_parts;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::ColumnDef;
use crate::syntax::ast::ObjectName;
use crate::syntax::ddl as syntax;
use crate::syntax::ddl::OptionValue;

enum InsertColumns<'a> {
    List(&'a [ObjectName]),
    ByName(&'static str),
}

fn copy_location(
    (path, span): (String, goose_parser::SourceSpan),
) -> exn::Result<String, SqlError> {
    if path.trim().is_empty() {
        exn::bail!(SqlError::invalid_sql("COPY path cannot be empty").with_span(span));
    }
    Ok(path)
}

impl SqlBinder<'_> {
    pub(super) fn bind_drop_table(
        &self,
        if_exists: bool,
        names: &[ObjectName],
        purge: bool,
        temporary: bool,
    ) -> exn::Result<SqlStatement, SqlError> {
        if names.len() != 1 {
            exn::bail!(SqlError::invalid_sql(
                "DROP TABLE requires exactly one table name"
            ));
        }
        let name = self.resolve_table_reference(&names[0])?;
        if name.is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "DROP TABLE requires a non-empty table name"
            ));
        }
        self.provider.validate_table_write(&name, temporary)?;
        Ok(SqlStatement::DropTable {
            name,
            temporary,
            if_exists,
            purge,
        })
    }

    fn bind_empty_create_table(
        &self,
        name: String,
        schema: Schema,
        if_not_exists: bool,
        already_exists: bool,
        options: EtlOptionBuilder,
        explaining: bool,
    ) -> exn::Result<SqlStatement, SqlError> {
        self.validate_registered_format(&options.format)?;
        if !matches!(
            options.format,
            SinkFormat::Iceberg | SinkFormat::Goose | SinkFormat::Custom(_)
        ) {
            exn::bail!(SqlError::invalid_sql(
                "Empty CREATE TABLE requires Iceberg, Goose, or a custom format"
            ));
        }
        if !options.options.iceberg_summary_properties.is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "Iceberg snapshot summary options ('summary.*') require a snapshot commit (use COPY or CREATE TABLE ... AS SELECT)"
            ));
        }
        if if_not_exists && already_exists {
            return Ok(SqlStatement::NoOp {
                message: format!("Table '{name}' already exists; skipped"),
            });
        }
        let or_replace = options.write_mode == SinkWriteMode::Overwrite;
        if !or_replace && already_exists {
            exn::bail!(SqlError::invalid_sql(format!(
                "Table '{name}' already exists"
            )));
        }
        let format_version = options.options.format_version.unwrap_or(3);
        let spec = self.resolve_create_table_sink(
            name.clone(),
            &schema,
            or_replace,
            options,
            false,
            explaining,
        )?;
        Ok(SqlStatement::CreateTable {
            name,
            temporary: false,
            schema,
            partition_by: spec.partition_by,
            location: spec.target_path,
            format: spec.format,
            format_version,
            options: Box::new(spec.options),
            or_replace,
            if_not_exists,
        })
    }

    fn resolve_create_table_sink(
        &self,
        table_name: String,
        schema: &Schema,
        or_replace: bool,
        mut opts: EtlOptionBuilder,
        has_query: bool,
        explaining: bool,
    ) -> exn::Result<SinkSpec, SqlError> {
        opts.resolve_columns(schema)?;
        let partition_by = opts.bind_partitions(schema, has_query)?;
        let target_path =
            self.resolve_ctas_path(&table_name, &mut opts, or_replace, has_query, explaining)?;
        opts.options.iceberg_catalog = self
            .provider
            .iceberg_catalog_for_create(&table_name, &target_path, &opts.format, or_replace)?
            .map(Box::new);
        if opts.format == SinkFormat::Goose
            && opts.options.goose_table.is_none()
            && (or_replace || opts.write_mode == SinkWriteMode::Overwrite)
        {
            opts.options.goose_table = self
                .provider
                .goose_table_for_overwrite(&table_name, &target_path)?;
        }
        opts.format
            .validate_persistent_target(&target_path, !opts.partition_by.is_empty())
            .map_err(SqlError::from)?;
        Ok(SinkSpec {
            target_path,
            table_name: Some(table_name),
            format: opts.format,
            write_mode: opts.write_mode,
            partition_by,
            options: opts.options,
        })
    }

    pub(super) fn validate_registered_format(
        &self,
        format: &SinkFormat,
    ) -> exn::Result<(), SqlError> {
        if let Some(driver) = format
            .custom_driver()
            .filter(|driver| !self.provider.has_custom_format(driver))
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "Unregistered format driver '{driver}'"
            )));
        }
        Ok(())
    }

    fn use_goose_default(&self, name: &str, location: Option<&str>) -> bool {
        match location {
            Some(location) => SinkFormat::infer_from_path(location) == Some(SinkFormat::Goose),
            None => self.provider.default_table_format_for(name) == Some(SinkFormat::Goose),
        }
    }

    fn schema_for_etl(
        &self,
        name: &str,
        folded: &str,
    ) -> exn::Result<Option<(String, Schema)>, SqlError> {
        lookup_catalog_name(name, folded, |candidate| {
            self.provider.table_schema_checked(candidate)
        })
    }

    fn resolve_ctas_path(
        &self,
        table_name: &str,
        opts: &mut EtlOptionBuilder,
        replace: bool,
        has_query: bool,
        explaining: bool,
    ) -> exn::Result<String, SqlError> {
        if opts.write_mode == SinkWriteMode::ErrorIfExists
            && self.provider.catalog_table_exists(table_name)?
        {
            exn::bail!(SqlError::invalid_sql(format!(
                "Table '{table_name}' already exists"
            )));
        }
        if let Some(path) = opts.location.take().filter(|path| !path.trim().is_empty()) {
            opts.options.explicit_location = true;
            return Ok(path);
        }
        // A warehouse name supplies one child component. Explicit locations are
        // resolved separately by commands that allow caller-selected destinations.
        if table_name == "." || table_name == ".." || table_name.contains(['/', '\\', ':', '\0']) {
            exn::bail!(SqlError::invalid_sql(
                "Invalid table name for an implicit warehouse path"
            ));
        }
        if (replace || opts.write_mode == SinkWriteMode::Overwrite)
            && let Some(target) = self
                .provider
                .resolve_write_target(table_name)?
                .implicit_target(table_name)?
        {
            if !opts.format_explicit && target.format == SinkFormat::Goose {
                opts.format = SinkFormat::Goose;
            }
            opts.options.explicit_location = target.options.explicit_location;
            return Ok(target.path);
        }
        if let Some(alias) = self.provider.read_only_catalog_for_table(table_name) {
            exn::bail!(SqlError::invalid_sql(format!(
                "Cannot create table '{table_name}' in read-only catalog '{alias}'"
            )));
        }
        let path = self.provider.new_table_location(table_name, has_query, !explaining)?.ok_or_else(|| {
                exn::Exn::new(SqlError::invalid_sql(format!(
                    "CREATE TABLE '{table_name}' needs a storage target. Configure --catalog <dir>, specify LOCATION '<path>', or use CREATE TEMP TABLE"
                )))
            })?;
        Ok(path)
    }

    pub(super) fn bind_delete(
        &mut self,
        name: &ObjectName,
        alias: Option<&crate::syntax::ast::Ident>,
        selection: Option<&crate::syntax::ast::Expr>,
    ) -> exn::Result<SqlStatement, SqlError> {
        self.provider.validate_source_read()?;
        let table_name = self.resolve_table_reference(name)?;
        let target = self.resolve_insert_target(&table_name)?;
        if target.format != SinkFormat::Iceberg {
            exn::bail!(SqlError::invalid_sql(
                "Row-level DELETE is currently supported only on Iceberg tables"
            ));
        }
        let base_schema = self
            .provider
            .table_schema_checked(&table_name)?
            .ok_or_else(|| {
                SqlError::table_not_found(self.provider.missing_table_message(&table_name))
            })?;
        let visible_len = base_schema.len();
        let mut suffix = 0usize;
        let (file_col, pos_col) = loop {
            let f = if suffix == 0 {
                "__goose_dml_file".to_owned()
            } else {
                format!("__goose_dml_file_{suffix}")
            };
            let p = if suffix == 0 {
                "__goose_dml_pos".to_owned()
            } else {
                format!("__goose_dml_pos_{suffix}")
            };
            let collides = |c: &str| {
                base_schema
                    .fields
                    .iter()
                    .any(|fld| fld.name.eq_ignore_ascii_case(c))
            };
            if !collides(&f) && !collides(&p) {
                break (f, p);
            }
            suffix += 1;
        };

        let mut scan_fields = base_schema.fields.clone();
        scan_fields.push(Field::new(&file_col, DataType::Utf8, false));
        scan_fields.push(Field::new(&pos_col, DataType::Int64, false));
        let scan_schema = Schema::new(scan_fields).with_global_ids();
        let file_field = scan_schema.field(visible_len).clone();
        let pos_field = scan_schema.field(visible_len + 1).clone();

        let qualifier = alias
            .map(declared_name)
            .unwrap_or_else(|| table_name.clone());
        let scan = LogicalPlan::TableScan(TableScanSpec::new(table_name.clone(), scan_schema));
        let mut scope =
            super::scope::BindScope::from_scan_schema(Some(qualifier), &scan.schema(), visible_len);
        scope.cols.truncate(visible_len);
        if alias.is_none() && name.0.len() > 1 {
            let folded = table_name != super::expr::object_name_str(name);
            let qualifiers = name
                .0
                .iter()
                .map(|part| {
                    if folded && part.quote_style.is_none() {
                        part.value.to_ascii_lowercase()
                    } else {
                        part.value.clone()
                    }
                })
                .collect::<Vec<_>>();
            for col in &mut scope.cols {
                col.qualifier_parts.clone_from(&qualifiers);
                col.qualifier_suffixes = true;
            }
        }
        let filtered = if let Some(pred) = selection {
            self.bind_where_filter(scan, pred, &scope, &Default::default())
                .map_err(|err| SqlError::at_span(err, pred.span))?
        } else {
            scan
        };

        let file_id = file_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator file column ID"))?;
        let pos_id = pos_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator pos column ID"))?;
        let proj_exprs = vec![
            Expr::Column {
                id: file_id,
                qualifier: None,
                name: file_field.name.clone(),
                data_type: DataType::Utf8,
            },
            Expr::Column {
                id: pos_id,
                qualifier: None,
                name: pos_field.name.clone(),
                data_type: DataType::Int64,
            },
        ];
        let proj_schema = Schema::new(vec![file_field, pos_field]);
        let plan = LogicalPlan::Project {
            input: Box::new(filtered),
            exprs: proj_exprs,
            schema: proj_schema,
        };
        Ok(SqlStatement::Delete {
            table: table_name,
            file_col,
            pos_col,
            plan,
            explain: None,
        })
    }

    pub(super) fn bind_insert(
        &mut self,
        name: &ObjectName,
        columns: &[ObjectName],
        by_name: bool,
        source: &crate::syntax::ast::Query,
        overwrite: bool,
        options: Vec<syntax::SqlOption>,
    ) -> exn::Result<SqlStatement, SqlError> {
        let table_name = self.resolve_table_reference(name)?;
        let mut target = self.resolve_insert_target(&table_name)?;
        if !options.is_empty() {
            if target.format != SinkFormat::Iceberg {
                exn::bail!(SqlError::invalid_sql(
                    "INSERT options require an Iceberg table"
                ));
            }
            for option in &options {
                let key = option.key_text().to_ascii_lowercase();
                if key != "expected_snapshot_id"
                    && !(key.starts_with("summary.")
                        && matches!(
                            option.value,
                            OptionValue::Scalar(syntax::OptionAtom::String(..))
                        ))
                {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Invalid INSERT option '{key}'"
                    )));
                }
            }
            let mut parsed =
                EtlOptionBuilder::new(SinkFormat::Iceberg, true, SinkWriteMode::Append);
            parsed.apply(options, "INSERT")?;
            parsed.finish_format_options("INSERT")?;
            match parsed.options.iceberg_expected_snapshot {
                goose_ir::IcebergSnapshotPrecondition::Unchecked => {}
                goose_ir::IcebergSnapshotPrecondition::RequireEmpty
                | goose_ir::IcebergSnapshotPrecondition::RequireSnapshot(0) => {
                    target.options.iceberg_expected_snapshot =
                        goose_ir::IcebergSnapshotPrecondition::RequireEmpty;
                }
                precondition @ goose_ir::IcebergSnapshotPrecondition::RequireSnapshot(_) => {
                    target.options.iceberg_expected_snapshot = precondition;
                }
            }
            target
                .options
                .iceberg_summary_properties
                .extend(parsed.options.iceberg_summary_properties);
        }
        let csv_hint = if is_passthrough_select_star(source)
            && let Some(target_schema) = self.provider.table_schema_checked(&table_name)?
        {
            if by_name {
                Some(super::InsertCsvHint::ByName(
                    target_schema
                        .fields
                        .iter()
                        .map(|f| (f.name.clone(), f.data_type.clone()))
                        .collect(),
                ))
            } else if !columns.is_empty() {
                let mut positional = Vec::with_capacity(columns.len());
                let mut all_found = true;
                for col in columns {
                    let col_name = super::expr::object_name_str(col);
                    if let Some(field) = target_schema
                        .fields
                        .iter()
                        .find(|f| f.name.eq_ignore_ascii_case(&col_name))
                    {
                        positional.push(field.data_type.clone());
                    } else {
                        all_found = false;
                        break;
                    }
                }
                all_found.then_some(super::InsertCsvHint::ByPosition(positional))
            } else {
                Some(super::InsertCsvHint::ByPosition(
                    target_schema
                        .fields
                        .iter()
                        .map(|f| f.data_type.clone())
                        .collect(),
                ))
            }
        } else {
            None
        };
        let prev_hint = std::mem::replace(&mut self.insert_csv_hint, csv_hint);
        let bound_source = self.bind_query(source);
        self.insert_csv_hint = prev_hint;
        let input_plan = bound_source?;
        let write_mode = if overwrite {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::Append
        };
        self.plan_insert_into(
            table_name,
            target,
            input_plan,
            if by_name {
                InsertColumns::ByName("INSERT BY NAME")
            } else {
                InsertColumns::List(columns)
            },
            write_mode,
        )
    }

    fn resolve_insert_target(&self, name: &str) -> exn::Result<SinkTableTarget, SqlError> {
        self.provider.validate_table_write(name, false)?;
        if let Some(target) = self
            .provider
            .resolve_write_target(name)?
            .implicit_target(name)?
        {
            self.validate_registered_format(&target.format)?;
            return Ok(target);
        }
        exn::bail!(SqlError::table_not_found(
            self.provider.missing_table_message(name)
        ));
    }

    fn plan_insert_into(
        &self,
        table_name: String,
        target: SinkTableTarget,
        mut input_plan: LogicalPlan,
        columns: InsertColumns<'_>,
        write_mode: SinkWriteMode,
    ) -> exn::Result<SqlStatement, SqlError> {
        if let Some(target_schema) = self.provider.table_schema_checked(&table_name)? {
            input_plan = align_insert_source(input_plan, &table_name, columns, &target_schema)?;
        } else if let InsertColumns::ByName(label) = columns {
            exn::bail!(SqlError::invalid_sql(format!(
                "{label} requires the target schema for '{table_name}' to match columns by name"
            )));
        }
        let normalized_parts = normalize_partition_cols(
            target.partition_by.iter().map(|value| IdentRef {
                value,
                quoted: true,
            }),
            &input_plan.schema(),
        )?;

        Ok(SqlStatement::Sink {
            input: input_plan,
            spec: Box::new(SinkSpec {
                target_path: target.path,
                table_name: Some(table_name),
                format: target.format,
                write_mode,
                partition_by: normalized_parts,
                options: target.options,
            }),
        })
    }

    pub(super) fn bind_copy(&mut self, copy: ParsedCopy) -> exn::Result<SqlStatement, SqlError> {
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
                let name = super::expr::object_name_str(&id);
                let folded = super::scope::fold_unquoted_parts(&id);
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

    pub(super) fn bind_copy_from(
        &self,
        copy: ParsedCopyFrom,
    ) -> exn::Result<SqlStatement, SqlError> {
        let location = copy_location(copy.location)?;
        let mut raw_options: Vec<(String, OptionValue, goose_parser::SourceSpan)> =
            Vec::with_capacity(copy.options.len());
        let mut seen = std::collections::HashSet::new();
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
                    if !matches!(opt.value, OptionValue::Scalar(syntax::OptionAtom::Identifier(id)) if id.value.eq_ignore_ascii_case("position"))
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
            .or_else(|| infer_copy_from_format(&location))
            .ok_or_else(|| {
                SqlError::invalid_sql(
                    "COPY FROM could not infer file format from path; specify FORMAT ('parquet', 'csv', 'tsv', 'jsonl', 'avro', 'goose', or a registered format)",
                )
            })?;

        let table_name = self.resolve_table_reference(&copy.name)?;
        let target = self.resolve_insert_target(&table_name)?;
        self.provider.validate_source_read()?;

        let spec = if self.provider.has_custom_format(&inferred) {
            let mut custom_options = std::collections::BTreeMap::new();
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
            let kind = match inferred.as_str() {
                "parquet" => "parquet",
                "csv" => "csv",
                "tsv" => "tsv",
                "jsonl" | "ndjson" | "json" => "jsonl",
                "avro" => "avro",
                "goose" => "goose",
                other => {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Unsupported COPY FROM format '{other}'"
                    )));
                }
            };
            let mut file_options = Vec::new();
            let mut all_varchar = false;
            for (key, value, span) in raw_options {
                let canonical = if key == "null" {
                    "nullstr"
                } else {
                    key.as_str()
                };
                match (kind, canonical) {
                    ("csv" | "tsv", "delimiter" | "quote" | "escape") => {
                        let OptionValue::Scalar(atom) = value else {
                            exn::bail!(
                                SqlError::invalid_sql(format!(
                                    "'{canonical}' requires a single-byte string"
                                ))
                                .with_span(span)
                            );
                        };
                        let raw = atom.into_text();
                        let decoded = if raw == r"\\" {
                            "\\".to_owned()
                        } else if canonical == "delimiter" && raw == r"\t" {
                            "\t".to_owned()
                        } else {
                            raw
                        };
                        if decoded.len() != 1 {
                            exn::bail!(
                                SqlError::invalid_sql(format!(
                                    "'{canonical}' requires a single-byte string"
                                ))
                                .with_span(span)
                            );
                        }
                        file_options.push((canonical.to_owned(), decoded));
                    }
                    ("csv" | "tsv", "sample_size") => {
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
                        if count <= 0 {
                            exn::bail!(
                                SqlError::invalid_sql("sample_size requires a positive integer")
                                    .with_span(span)
                            );
                        }
                        file_options.push((canonical.to_owned(), count.to_string()));
                    }
                    ("csv" | "tsv" | "jsonl", "ignore_errors")
                    | ("csv" | "tsv", "header" | "all_varchar" | "null_padding")
                    | ("parquet" | "avro" | "csv" | "tsv" | "jsonl", "filename") => {
                        let flag = match value {
                            OptionValue::Flag => true,
                            OptionValue::Scalar(atom) => {
                                match atom.into_text().trim().to_ascii_lowercase().as_str() {
                                    "true" | "1" => true,
                                    "false" | "0" => false,
                                    _ => exn::bail!(
                                        SqlError::invalid_sql(format!(
                                            "'{canonical}' requires a boolean"
                                        ))
                                        .with_span(span)
                                    ),
                                }
                            }
                            OptionValue::List(_) => exn::bail!(
                                SqlError::invalid_sql(format!("'{canonical}' requires a boolean"))
                                    .with_span(span)
                            ),
                        };
                        if canonical == "header" && !flag {
                            by_position = true;
                        }
                        if canonical == "all_varchar" {
                            all_varchar = flag;
                        }
                        file_options.push((canonical.to_owned(), flag.to_string()));
                    }
                    ("csv" | "tsv", "nullstr") => match value {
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
                            "Unsupported COPY FROM ({kind}) option '{key}'"
                        ))
                        .with_span(span)
                    ),
                }
            }
            if matches!(kind, "csv" | "tsv")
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
            super::TableFunctionSpec::File {
                format: kind.to_owned(),
                location,
                snapshot_id: None,
                timestamp_ms: None,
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

    pub(super) fn bind_create_table(
        &mut self,
        create: ParsedCreate,
        explaining: bool,
    ) -> exn::Result<SqlStatement, SqlError> {
        let ParsedCreate {
            temporary,
            table_name,
            source,
            partition_fields,
            partition_span,
            partition_columns,
            storage_span,
            options: raw_options,
            iceberg,
            column_overrides,
            or_replace,
            if_not_exists,
            order_by,
        } = create;
        if !order_by.is_empty() && (temporary || matches!(source, CreateSource::Columns(_))) {
            exn::bail!(SqlError::invalid_sql(
                "Storage ORDER BY requires persistent CREATE TABLE AS SELECT"
            ));
        }
        let span = table_name.0.first().and_then(|id| id.span);
        let table_name = super::scope::fold_unquoted_parts(&table_name);
        if table_name.is_empty() {
            exn::bail!(
                SqlError::invalid_sql("CREATE TABLE requires a non-empty table name")
                    .with_span(span)
            );
        }
        let format = if iceberg {
            SinkFormat::Iceberg
        } else {
            SinkFormat::Parquet
        };
        let mode = if or_replace {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::ErrorIfExists
        };
        let mut options = EtlOptionBuilder::new(format, iceberg, mode);
        // Resolve the target format before interpreting driver-specific options or Iceberg table
        // properties.
        let (raw_options, deferred): (Vec<_>, Vec<_>) = raw_options
            .into_iter()
            .partition(EtlOptionBuilder::is_sink_option);
        if temporary {
            if let Some(column) = column_overrides.first() {
                exn::bail!(
                    SqlError::invalid_sql("TEMP tables do not support ENCODING/COMPRESSION")
                        .with_span(column.span)
                );
            }
            if iceberg || storage_span.is_some() {
                exn::bail!(
                    SqlError::invalid_sql(
                        "TEMP tables do not support storage or partition options"
                    )
                    .with_span(storage_span)
                );
            }
        }
        options.partition_by = partition_fields;
        options.partition_span = partition_span;
        options.column_overrides = column_overrides;
        let explicit_profile = raw_options.iter().any(|o| {
            matches!(
                o.key_text().to_ascii_lowercase().as_str(),
                "profile" | "encoder_profile"
            )
        });
        options.apply(raw_options, "CREATE TABLE")?;
        if temporary {
            options.format = SinkFormat::Memory;
        } else if matches!(source, CreateSource::Columns(_)) && !options.format_explicit {
            options.format = SinkFormat::Iceberg;
        }
        self.provider.validate_table_write(&table_name, temporary)?;
        if !temporary
            && !options.format_explicit
            && self.use_goose_default(&table_name, options.location.as_deref())
        {
            options.format = SinkFormat::Goose;
        }
        if !temporary
            && !options.format_explicit
            && self.provider.default_table_format_for(&table_name) == Some(SinkFormat::Iceberg)
        {
            options.format = SinkFormat::Iceberg;
        }
        if options.format == SinkFormat::Iceberg {
            // Deferred entries were partitioned away from every sink option and legacy alias.
            options.table_properties(deferred)?;
            if !or_replace
                && options
                    .options
                    .iceberg_table_properties
                    .values()
                    .any(Option::is_none)
            {
                exn::bail!(SqlError::invalid_sql(
                    "Removing properties requires CREATE OR REPLACE TABLE"
                ));
            }
            if or_replace && explicit_profile {
                options.options.iceberg_table_properties.insert(
                    "goose.write.profile".into(),
                    Some(options.options.profile.as_str().into()),
                );
            }
        } else if !deferred.is_empty() {
            options.apply(deferred, "CREATE TABLE")?;
        }
        let declared = bind_declared_schema(&source, &partition_columns, &mut options)?;
        options.finish_format_options("CREATE TABLE")?;
        let already_exists = self.provider.catalog_table_exists(&table_name)?;
        if temporary && if_not_exists && already_exists && !explaining {
            return Ok(SqlStatement::NoOp {
                message: format!("Table '{table_name}' already exists; skipped"),
            });
        }
        if temporary && already_exists && !or_replace && !if_not_exists {
            exn::bail!(SqlError::invalid_sql(format!(
                "Table '{table_name}' already exists"
            )));
        }
        let (query, declared) = match (source, declared) {
            (CreateSource::Columns(_), Some(schema)) if temporary => {
                return Ok(SqlStatement::CreateTable {
                    location: self.provider.temporary_table_location(&table_name),
                    name: table_name,
                    temporary,
                    schema,
                    partition_by: Vec::new(),
                    format: SinkFormat::Memory,
                    format_version: 0,
                    options: Box::default(),
                    or_replace,
                    if_not_exists,
                });
            }
            (CreateSource::Columns(_), Some(schema)) => {
                return self.bind_empty_create_table(
                    table_name,
                    schema,
                    if_not_exists,
                    already_exists,
                    options,
                    explaining,
                );
            }
            (CreateSource::Query(query, _), declared) => (query, declared),
            (CreateSource::Columns(_), None) => unreachable!("empty CREATE has column definitions"),
        };
        self.validate_registered_format(&options.format)?;
        if if_not_exists && already_exists {
            if explaining {
                exn::bail!(SqlError::invalid_sql(
                    "EXPLAIN on skipped CTAS IF NOT EXISTS is not supported"
                ));
            }
            return Ok(SqlStatement::NoOp {
                message: format!("Table '{table_name}' already exists; skipped"),
            });
        }
        let input = self.bind_query(&query)?;
        let input = if let Some(schema) = declared {
            align_ctas_schema(input, &schema)?
        } else if !partition_columns.is_empty() {
            bind_inferred_partitions(input, &partition_columns, &mut options)?
        } else {
            input
        };
        let mut spec = if temporary {
            let mut spec = SinkSpec::new(
                self.provider.temporary_table_location(&table_name),
                SinkFormat::Memory,
                options.write_mode,
            );
            spec.table_name = Some(table_name);
            spec
        } else {
            self.resolve_create_table_sink(
                table_name,
                &input.schema(),
                or_replace,
                options,
                true,
                explaining,
            )?
        };
        let mut input = input;
        if !order_by.is_empty() {
            let scope = super::scope::BindScope::from_schema(None, &input.schema());
            let order = crate::syntax::ast::OrderBy {
                kind: crate::syntax::ast::OrderByKind::Expressions(order_by),
            };
            input = self.bind_order_by(input, &scope, &order)?;
            if spec.format == SinkFormat::Iceberg {
                let LogicalPlan::Sort { exprs, .. } = &input else {
                    unreachable!()
                };
                for key in exprs {
                    let goose_ir::Expr::Column { name, .. } = &key.expr else {
                        exn::bail!(SqlError::invalid_sql(
                            "Iceberg storage ORDER BY supports output columns only (name, alias or ordinal)"
                        ));
                    };
                    spec.options.sort_order.push(goose_ir::SinkSortField {
                        name: name.clone(),
                        asc: key.asc,
                        nulls_first: key.nulls_first,
                    });
                }
            }
        }
        Ok(SqlStatement::Sink {
            input,
            spec: Box::new(spec),
        })
    }
}

fn lookup_catalog_name<T>(
    name: &str,
    folded: &str,
    lookup: impl Fn(&str) -> exn::Result<Option<T>, SqlError>,
) -> exn::Result<Option<(String, T)>, SqlError> {
    if let Some(found) = lookup(name)? {
        return Ok(Some((name.to_owned(), found)));
    }
    if folded == name {
        return Ok(None);
    }
    Ok(lookup(folded)?.map(|found| (folded.to_owned(), found)))
}

fn align_ctas_schema(input: LogicalPlan, schema: &Schema) -> exn::Result<LogicalPlan, SqlError> {
    let source = input.schema();
    if source.len() != schema.len() {
        exn::bail!(SqlError::invalid_sql(format!(
            "CTAS declares {} columns but query produces {}",
            schema.len(),
            source.len()
        )));
    }
    let exprs = source
        .fields
        .iter()
        .zip(&schema.fields)
        .map(|(from, to)| align_expr_to_field(goose_ir::col_ref(from), &from.data_type, to))
        .collect();
    Ok(LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema: schema.with_global_ids(),
    })
}

fn copy_positions(
    source: &Schema,
    target: &Schema,
    label: &str,
) -> exn::Result<Vec<usize>, SqlError> {
    let mut indices = HashMap::with_capacity(source.len());
    for (index, field) in source.fields.iter().enumerate() {
        if indices
            .insert(field.name.to_ascii_lowercase(), Some(index))
            .is_some()
        {
            exn::bail!(SqlError::ambiguous_column(format!(
                "Duplicate {label} source column '{}'",
                field.name
            )));
        }
    }
    let mut positions = Vec::with_capacity(target.len());
    for field in &target.fields {
        let key = field.name.to_ascii_lowercase();
        let index = indices.get_mut(&key).ok_or_else(|| {
            SqlError::invalid_sql(format!("{label} missing source column '{}'", field.name))
        })?;
        positions.push(index.take().ok_or_else(|| {
            SqlError::ambiguous_column(format!("Duplicate {label} target column '{}'", field.name))
        })?);
    }
    if let Some(index) = indices.values().flatten().min() {
        exn::bail!(SqlError::invalid_sql(format!(
            "Unmatched {label} source column '{}'",
            source.fields[*index].name
        )));
    }
    Ok(positions)
}

fn align_insert_source(
    input_plan: LogicalPlan,
    table_name: &str,
    columns: InsertColumns<'_>,
    target_schema: &Schema,
) -> exn::Result<LogicalPlan, SqlError> {
    let src_schema = input_plan.schema();
    let positions: Vec<Option<usize>> = if let InsertColumns::List(columns) = columns
        && !columns.is_empty()
    {
        if columns.len() != src_schema.len() {
            exn::bail!(SqlError::invalid_sql(format!(
                "INSERT column list has {} columns but source query produces {}",
                columns.len(),
                src_schema.len()
            )));
        }
        let mut positions = vec![None; target_schema.len()];
        for (source, name) in columns.iter().enumerate() {
            let parts = ident_parts(name);
            let [name] = parts.as_slice() else {
                exn::bail!(SqlError::invalid_sql(
                    "INSERT requires unqualified column names"
                ));
            };
            let mut matches = target_schema
                .fields
                .iter()
                .enumerate()
                .filter(|(_, field)| name.matches(&field.name));
            let Some((target, _)) = matches.next() else {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Unknown INSERT target column '{}'",
                    name.value
                )));
            };
            if matches.next().is_some() || positions[target].is_some() {
                exn::bail!(SqlError::ambiguous_column(format!(
                    "Ambiguous INSERT target column '{}'",
                    name.value
                )));
            }
            positions[target] = Some(source);
        }
        for (pos, tf) in positions.iter().zip(&target_schema.fields) {
            if pos.is_none() && !tf.nullable {
                exn::bail!(SqlError::invalid_sql(format!(
                    "INSERT into '{table_name}' is missing non-nullable column '{}'",
                    tf.name
                )));
            }
        }
        positions
    } else if let InsertColumns::ByName(label) = columns {
        copy_positions(&src_schema, target_schema, label)?
            .into_iter()
            .map(Some)
            .collect()
    } else {
        if src_schema.len() != target_schema.len() {
            exn::bail!(SqlError::invalid_sql(format!(
                "INSERT into '{table_name}' column count mismatch: target has {} columns, source produces {}",
                target_schema.len(),
                src_schema.len()
            )));
        }
        (0..target_schema.len()).map(Some).collect()
    };
    if positions
        .iter()
        .copied()
        .eq((0..target_schema.len()).map(Some))
        && src_schema.same_layout(target_schema)
    {
        return Ok(input_plan);
    }

    let mut exprs = Vec::with_capacity(target_schema.len());
    let mut fields = Vec::with_capacity(target_schema.len());
    for (pos, tf) in positions.into_iter().zip(&target_schema.fields) {
        let expr = match pos {
            Some(pos) => {
                let sf = &src_schema.fields[pos];
                align_expr_to_field(goose_ir::col_ref(sf), &sf.data_type, tf)
            }
            None => goose_ir::lit(goose_ir::ScalarValue::Null(tf.data_type.clone())),
        };
        exprs.push(expr);
        fields.push(tf.clone().with_id(goose_ir::next_column_id()));
    }
    Ok(LogicalPlan::Project {
        input: Box::new(input_plan),
        exprs,
        schema: Schema::new(fields),
    })
}

fn temporal_type(ty: &ast::DataType) -> Option<IcebergTemporalType> {
    match ty.name.as_str() {
        "TIME" => Some(IcebergTemporalType::Time),
        "TIMESTAMPTZ" => Some(IcebergTemporalType::Timestamptz),
        "TIMESTAMP" if ty.time_zone == Some(true) => Some(IcebergTemporalType::Timestamptz),
        "TIMESTAMP" => Some(IcebergTemporalType::Timestamp),
        _ => None,
    }
}

fn bind_declared_schema(
    source: &CreateSource,
    partition_columns: &[ColumnDef],
    options: &mut EtlOptionBuilder,
) -> exn::Result<Option<Schema>, SqlError> {
    let columns = match source {
        CreateSource::Columns(cols) | CreateSource::Query(_, Some(cols)) => cols.as_slice(),
        CreateSource::Query(_, None) => return Ok(None),
    };
    let mut fields = Vec::new();
    let mut seen_partitions = std::collections::HashSet::new();
    for (definitions, partition) in [(columns, false), (partition_columns, true)] {
        let bound = bind_column_defs(definitions, &options.format, !partition)?;
        for (column, field) in definitions.iter().zip(bound) {
            let ty = temporal_type(&column.data_type);
            let temporal = &mut options.options.iceberg_temporal_columns;
            let span = column.name.span.unwrap_or(column.data_type.span);
            if partition
                && let Some(index) = resolve_partition_col((&column.name).into(), &fields)
                    .map_err(|e| SqlError::at_span(e, span))?
            {
                let existing = &mut fields[index];
                if !seen_partitions.insert(existing.name.clone()) {
                    exn::bail!(
                        SqlError::invalid_sql(format!(
                            "Duplicate partition column '{}'",
                            existing.name
                        ))
                        .with_span(column.name.span)
                    );
                }
                if existing.data_type != field.data_type
                    || (options.format == SinkFormat::Iceberg
                        && temporal.get(&existing.name).copied() != ty)
                {
                    exn::bail!(
                        SqlError::invalid_sql(format!(
                            "Conflicting type for partition column '{}'",
                            existing.name
                        ))
                        .with_span(column.data_type.span)
                    );
                }
                existing.nullable &= field.nullable;
                continue;
            }
            if partition {
                seen_partitions.insert(field.name.clone());
            }
            if options.format == SinkFormat::Iceberg
                && let Some(ty) = ty
            {
                temporal.insert(field.name.clone(), ty);
            }
            fields.push(field);
        }
    }
    Ok(Some(Schema::new(fields)))
}

/// Typed partitions constrain the query output without adding or reordering its fields.
fn bind_inferred_partitions(
    input: LogicalPlan,
    columns: &[ColumnDef],
    options: &mut EtlOptionBuilder,
) -> exn::Result<LogicalPlan, SqlError> {
    let mut schema = input.schema();
    let bound = bind_column_defs(columns, &options.format, false)?;
    let mut nullability = HashMap::new();
    for (column, declared) in columns.iter().zip(bound) {
        let source = partition_source((&column.name).into(), &schema, true)
            .map_err(|e| SqlError::at_span(e, column.name.span.unwrap_or(column.data_type.span)))?;
        // Quoted and unquoted declarations can resolve to the same output field.
        if nullability
            .insert(source.name.clone(), declared.nullable)
            .is_some()
        {
            exn::bail!(
                SqlError::invalid_sql(format!("Duplicate partition column '{}'", source.name))
                    .with_span(column.name.span)
            );
        }
        if source.data_type != declared.data_type {
            exn::bail!(
                SqlError::invalid_sql(format!(
                    "Conflicting type for partition column '{}': query produces {}",
                    source.name, source.data_type
                ))
                .with_span(column.data_type.span)
            );
        }
        if options.format == SinkFormat::Iceberg
            && let Some(ty) = temporal_type(&column.data_type)
        {
            options
                .options
                .iceberg_temporal_columns
                .insert(source.name.clone(), ty);
        }
    }
    // Enforce NOT NULL in the sink's output schema without relaxing inferred constraints.
    let mut changed = false;
    for field in &mut schema.fields {
        if field.nullable && nullability.get(&field.name) == Some(&false) {
            field.nullable = false;
            changed = true;
        }
    }
    if changed {
        align_ctas_schema(input, &schema)
    } else {
        Ok(input)
    }
}

fn bind_column_defs(
    columns: &[ColumnDef],
    format: &SinkFormat,
    reject_duplicates: bool,
) -> exn::Result<Vec<Field>, SqlError> {
    let mut fields = Vec::with_capacity(columns.len());
    for col in columns {
        let field =
            bind_single_column_def(col).map_err(|e| SqlError::at_span(e, col.data_type.span))?;
        if col.data_type.name == "TIME" && *format != SinkFormat::Iceberg {
            exn::bail!(
                SqlError::invalid_sql("TIME columns require USING ICEBERG")
                    .with_span(col.data_type.span)
            );
        }
        if reject_duplicates && fields.iter().any(|other: &Field| other.name == field.name) {
            exn::bail!(SqlError::invalid_sql(format!(
                "Duplicate column name '{}' in CREATE TABLE",
                field.name
            )));
        }
        fields.push(field);
    }
    Ok(fields)
}

/// The execution type of a declared column and the Iceberg type it stands for, if ambiguous.
pub(super) fn bind_column_type(
    ty: &ast::DataType,
) -> exn::Result<(DataType, Option<IcebergTemporalType>), SqlError> {
    let data_type = if ty.name == "TIME"
        && matches!(ty.precision, None | Some(6))
        && ty.time_zone != Some(true)
    {
        DataType::Int64
    } else {
        bind_data_type(ty)?
    };
    Ok((data_type, temporal_type(ty)))
}

fn bind_single_column_def(col: &ColumnDef) -> exn::Result<Field, SqlError> {
    let (data_type, _) = bind_column_type(&col.data_type)?;
    Ok(Field::new(
        declared_name(&col.name),
        data_type,
        col.nullable,
    ))
}

fn align_expr_to_field(expr: Expr, src_type: &DataType, target: &Field) -> Expr {
    if *src_type != target.data_type {
        cast(expr, target.data_type.clone())
    } else {
        expr
    }
}

fn is_passthrough_select_star(query: &crate::syntax::ast::Query) -> bool {
    if query.with.is_some() {
        return false;
    }
    let crate::syntax::ast::SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    if select.from.len() != 1
        || !select.from[0].joins.is_empty()
        || !matches!(select.group_by, crate::syntax::ast::GroupByExpr::Expressions(ref exprs) if exprs.is_empty())
        || select.having.is_some()
        || select.projection.len() != 1
    {
        return false;
    }
    if !matches!(
        &select.from[0].relation,
        crate::syntax::ast::TableFactor::Table {
            name,
            alias,
            args,
            sample: None,
            version: None,
            ..
        } if alias.as_ref().is_none_or(|a| a.columns.is_empty())
            && (args.is_some()
                || matches!(name.0.as_slice(), [part] if part.quote_style == Some('\'')))
    ) {
        return false;
    }
    matches!(
        &select.projection[0],
        crate::syntax::ast::SelectItem::Wildcard(opts)
            if opts.columns_pattern.is_none()
                && opts.opt_ilike.is_none()
                && opts.opt_exclude.is_none()
                && opts.opt_except.is_none()
                && opts.opt_replace.is_none()
                && opts.opt_rename.is_none()
    )
}

pub(super) fn infer_copy_from_format(location: &str) -> Option<String> {
    let clean = location.trim().split(['?', '#']).next().unwrap_or(location);
    let lower = clean.to_ascii_lowercase();
    let stripped = lower
        .strip_suffix(".gz")
        .or_else(|| lower.strip_suffix(".zst"))
        .or_else(|| lower.strip_suffix(".zstd"))
        .unwrap_or(&lower);
    let (_, ext) = stripped.rsplit_once('.')?;
    match ext {
        "parquet" => Some("parquet".to_owned()),
        "csv" => Some("csv".to_owned()),
        "tsv" => Some("tsv".to_owned()),
        "jsonl" | "ndjson" | "json" => Some("jsonl".to_owned()),
        "avro" => Some("avro".to_owned()),
        "goose" => Some("goose".to_owned()),
        _ => None,
    }
}
