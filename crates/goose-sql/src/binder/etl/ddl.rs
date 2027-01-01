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
use std::collections::HashSet;

use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_parser::CreateConflict;

use crate::binder::SqlBinder;
use crate::binder::SqlStatement;
use crate::binder::declared_name;
use crate::binder::etl::align_expr_to_field;
use crate::binder::etl::bind_column_type;
use crate::binder::etl::options::EtlOptionBuilder;
use crate::binder::etl::options::partition_source;
use crate::binder::etl::options::resolve_partition_col;
use crate::binder::etl::temporal_type;
use crate::binder::scope::BindScope;
use crate::binder::scope::fold_unquoted_parts;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::ColumnDef;
use crate::syntax::ast::CreateSource;
use crate::syntax::ast::ObjectName;
use crate::syntax::ast::ParsedCreate;

impl SqlBinder<'_> {
    pub(crate) fn bind_drop_table(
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
        if names[0].0.is_empty() || names[0].0.iter().any(|id| id.value.is_empty()) {
            exn::bail!(SqlError::invalid_sql(
                "DROP TABLE requires a non-empty table name"
            ));
        }
        let name = self.resolve_table_reference(&names[0])?;
        self.provider.validate_table_write(&name, temporary)?;
        Ok(SqlStatement::DropTable {
            name,
            temporary,
            if_exists,
            purge,
        })
    }

    pub(crate) fn bind_truncate_table(
        &self,
        table: &ObjectName,
        if_exists: bool,
    ) -> exn::Result<SqlStatement, SqlError> {
        if table.0.is_empty() || table.0.iter().any(|id| id.value.is_empty()) {
            exn::bail!(SqlError::invalid_sql(
                "TRUNCATE TABLE requires a non-empty table name"
            ));
        }
        let name = self.resolve_table_reference(table)?;
        self.provider.validate_table_write(&name, false)?;
        Ok(SqlStatement::TruncateTable { name, if_exists })
    }

    fn bind_empty_create_table(
        &self,
        name: String,
        schema: Schema,
        conflict: CreateConflict,
        already_exists: bool,
        options: EtlOptionBuilder,
        explaining: bool,
    ) -> exn::Result<SqlStatement, SqlError> {
        self.validate_registered_format(&options.format)?;
        if !matches!(
            options.format,
            SinkFormat::Iceberg
                | SinkFormat::Goose
                | SinkFormat::Parquet
                | SinkFormat::Csv
                | SinkFormat::Jsonl
                | SinkFormat::Custom(_)
        ) {
            exn::bail!(SqlError::invalid_sql(
                "Empty CREATE TABLE requires a persistent table format"
            ));
        }
        if !options.options.commit_properties.is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "Commit summary options ('commit.*' / 'summary.*') require a snapshot commit (use COPY or CREATE TABLE ... AS SELECT)"
            ));
        }
        if conflict == CreateConflict::Ignore && already_exists {
            return Ok(SqlStatement::NoOp {
                message: format!("Table '{name}' already exists; skipped"),
            });
        }
        let or_replace = conflict == CreateConflict::Replace;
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
        if matches!(spec.format, SinkFormat::Jsonl | SinkFormat::Csv)
            && spec.options.cas_generic_catalog.is_none()
        {
            let fmt = spec.format.as_str();
            exn::bail!(SqlError::invalid_sql(format!(
                "Schema-only CREATE TABLE ... USING {fmt} requires a 'cas' catalog to persist column types; use CREATE TABLE ... AS SELECT or a self-describing format ('parquet', 'goose', or 'iceberg')"
            )));
        }
        Ok(SqlStatement::CreateTable {
            name,
            temporary: false,
            schema,
            partition_by: spec.partition_by,
            location: spec.target_path,
            format: spec.format,
            format_version,
            options: Box::new(spec.options),
            conflict,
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
        if opts.options.iceberg_catalog.is_none() {
            opts.options.cas_generic_catalog = self
                .provider
                .cas_generic_catalog_for_create(
                    &table_name,
                    &target_path,
                    &opts.format,
                    or_replace,
                )?
                .map(Box::new);
        }
        if opts.format == SinkFormat::Goose
            && opts.options.goose_table.is_none()
            && (or_replace || opts.write_mode == SinkWriteMode::Overwrite)
        {
            opts.options.goose_table = self
                .provider
                .goose_table_for_overwrite(&table_name, &target_path)?
                .map(Into::into);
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

    fn use_goose_default(&self, name: &str, location: Option<&str>) -> bool {
        match location {
            Some(location) => SinkFormat::infer_from_path(location) == Some(SinkFormat::Goose),
            None => self.provider.default_table_format_for(name) == Some(SinkFormat::Goose),
        }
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
        let valid_parts = goose_ir::RelationRef::parse(table_name).is_some_and(|rel| {
            rel.parts().iter().all(|part| {
                !part.is_empty()
                    && part != "."
                    && part != ".."
                    && !part.contains(['/', '\\', ':', '\0'])
            })
        });
        if !valid_parts {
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
            if target.format == opts.format {
                opts.options.explicit_location = target.options.explicit_location;
                return Ok(target.path);
            }
        }
        if let Some(alias) = self.provider.read_only_catalog_for_table(table_name) {
            exn::bail!(SqlError::new(
                goose_ir::ErrorCode::AccessDenied,
                format!("Cannot write into read-only catalog '{alias}'"),
            ));
        }
        let path = self
            .provider
            .new_table_location(table_name, has_query, !explaining)?
            .ok_or_else(|| {
                exn::Exn::new(SqlError::invalid_sql(format!(
                    "CREATE TABLE '{table_name}' needs a storage target. Configure --catalog <dir>, specify LOCATION '<path>', or use CREATE TEMP TABLE"
                )))
            })?;
        Ok(path)
    }

    pub(crate) fn bind_create_table(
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
            column_overrides,
            conflict,
            order_by,
        } = create;
        let or_replace = conflict == CreateConflict::Replace;
        if !order_by.is_empty()
            && (temporary
                || matches!(
                    source,
                    CreateSource::Columns(_) | CreateSource::Clone { .. }
                ))
        {
            exn::bail!(SqlError::invalid_sql(
                "Storage ORDER BY requires persistent CREATE TABLE AS SELECT"
            ));
        }
        let span = table_name.0.first().and_then(|id| id.span);
        if table_name.0.is_empty() || table_name.0.iter().any(|id| id.value.is_empty()) {
            exn::bail!(
                SqlError::invalid_sql("CREATE TABLE requires a non-empty table name")
                    .with_span(span)
            );
        }
        let table_name = fold_unquoted_parts(&table_name);
        let mode = if or_replace {
            SinkWriteMode::Overwrite
        } else {
            SinkWriteMode::ErrorIfExists
        };
        let mut options = EtlOptionBuilder::new(SinkFormat::Parquet, false, mode);
        // Resolve the target format before interpreting driver-specific options or Iceberg table
        // properties.
        let (raw_options, deferred): (Vec<_>, Vec<_>) = raw_options
            .into_iter()
            .partition(EtlOptionBuilder::is_sink_option);
        if matches!(source, CreateSource::Clone { .. }) {
            if let Some(column) = column_overrides.first() {
                exn::bail!(
                    SqlError::invalid_sql(
                        "CREATE TABLE ... CLONE does not support ENCODING/COMPRESSION"
                    )
                    .with_span(column.span)
                );
            }
            if let Some(opt) = deferred.first() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "CREATE TABLE ... CLONE does not support WITH option '{}'",
                    opt.key_text()
                )));
            }
            for opt in &raw_options {
                let key = opt.key_text().to_ascii_lowercase();
                if !matches!(key.as_str(), "location" | "format" | "overwrite") {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "CREATE TABLE ... CLONE does not support WITH option '{}'",
                        opt.key_text()
                    )));
                }
            }
        }
        if temporary {
            if let Some(column) = column_overrides.first() {
                exn::bail!(
                    SqlError::invalid_sql("TEMP tables do not support ENCODING/COMPRESSION")
                        .with_span(column.span)
                );
            }
            if storage_span.is_some() {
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
        let or_replace = options.write_mode == SinkWriteMode::Overwrite;
        if conflict == CreateConflict::Ignore && or_replace {
            exn::bail!(SqlError::invalid_sql(
                "CREATE TABLE IF NOT EXISTS cannot be combined with OVERWRITE = TRUE"
            ));
        }
        let conflict = if or_replace {
            CreateConflict::Replace
        } else if conflict == CreateConflict::Replace {
            CreateConflict::Error
        } else {
            conflict
        };
        let if_not_exists = conflict == CreateConflict::Ignore;
        if temporary {
            if matches!(source, CreateSource::Clone { .. }) {
                exn::bail!(SqlError::invalid_sql(
                    "CREATE TEMP TABLE ... CLONE is not supported; use CREATE TABLE ... CLONE"
                ));
            }
            options.format = SinkFormat::Memory;
        } else if matches!(
            source,
            CreateSource::Columns(_) | CreateSource::Clone { .. }
        ) && !options.format_explicit
        {
            options.format = SinkFormat::Iceberg;
        }
        self.provider.validate_table_write(&table_name, temporary)?;
        if !temporary
            && !options.format_explicit
            && !matches!(source, CreateSource::Clone { .. })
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
        let accepts_table_properties = options.format == SinkFormat::Iceberg
            || (options.format.custom_driver().is_none()
                && self.provider.supports_catalog_table_properties(&table_name));
        if accepts_table_properties {
            // Deferred entries were partitioned away from every sink option and legacy alias.
            options.table_properties(deferred)?;
            if !or_replace
                && options
                    .options
                    .table_properties
                    .values()
                    .any(Option::is_none)
            {
                exn::bail!(SqlError::invalid_sql(
                    "Removing properties requires CREATE OR REPLACE TABLE"
                ));
            }
            if options.format == SinkFormat::Iceberg && or_replace && explicit_profile {
                options.options.table_properties.insert(
                    "goose.write.profile".into(),
                    Some(options.options.profile.as_str().into()),
                );
            }
        } else if !deferred.is_empty() {
            options.apply(deferred, "CREATE TABLE")?;
        }
        let declared = bind_declared_schema(&source, &partition_columns, &mut options)?;
        options.finish_format_options_for_table(Some(&table_name), "CREATE TABLE")?;
        let already_exists = self.provider.catalog_table_exists(&table_name)?;
        if temporary && if_not_exists && already_exists && !explaining {
            return Ok(SqlStatement::NoOp {
                message: format!("Table '{table_name}' already exists; skipped"),
            });
        }
        if temporary && already_exists && conflict == CreateConflict::Error {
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
                    conflict,
                });
            }
            (CreateSource::Columns(_), Some(schema)) => {
                return self.bind_empty_create_table(
                    table_name,
                    schema,
                    conflict,
                    already_exists,
                    options,
                    explaining,
                );
            }
            (
                CreateSource::Clone {
                    source: src_name,
                    version,
                },
                _,
            ) => {
                if options.format != SinkFormat::Iceberg {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Table '{table_name}' (format '{}') does not support CLONE",
                        options.format.as_str()
                    )));
                }
                if !options.partition_by.is_empty() || !partition_columns.is_empty() {
                    exn::bail!(SqlError::invalid_sql(
                        "CREATE TABLE ... CLONE inherits the source partition specification and does not accept PARTITION BY"
                    ));
                }
                if !options.options.commit_properties.is_empty() {
                    exn::bail!(SqlError::invalid_sql(
                        "CREATE TABLE ... CLONE does not accept snapshot summary options ('commit.*' / 'summary.*')"
                    ));
                }
                self.provider.validate_source_read()?;
                let resolved_source = self.resolve_table_reference(&src_name)?;
                if resolved_source.is_empty() {
                    exn::bail!(SqlError::invalid_sql(
                        "CREATE TABLE ... CLONE requires a non-empty source table name"
                    ));
                }
                let time_travel = version
                    .as_ref()
                    .map(|v| self.bind_table_version(v))
                    .transpose()?;
                if if_not_exists && already_exists {
                    return Ok(SqlStatement::NoOp {
                        message: format!("Table '{table_name}' already exists; skipped"),
                    });
                }
                if !or_replace && already_exists {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Table '{table_name}' already exists"
                    )));
                }
                if or_replace
                    && options.location.is_none()
                    && let Some(target) = self
                        .provider
                        .resolve_write_target(&table_name)?
                        .implicit_target(&table_name)?
                    && target.format != SinkFormat::Iceberg
                {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "CREATE OR REPLACE TABLE '{table_name}' CLONE cannot replace non-Iceberg table without an explicit LOCATION"
                    )));
                }
                let target_path = self.resolve_ctas_path(
                    &table_name,
                    &mut options,
                    or_replace,
                    true,
                    explaining,
                )?;
                if target_path.starts_with("memory:") {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "CREATE TABLE '{table_name}' CLONE cannot target an in-memory location"
                    )));
                }
                SinkFormat::Iceberg
                    .validate_persistent_target(&target_path, false)
                    .map_err(SqlError::from)?;
                options.options.iceberg_catalog = self
                    .provider
                    .iceberg_catalog_for_create(
                        &table_name,
                        &target_path,
                        &SinkFormat::Iceberg,
                        or_replace,
                    )?
                    .map(Box::new);
                return Ok(SqlStatement::CloneTable {
                    name: table_name,
                    source: resolved_source,
                    time_travel,
                    location: target_path,
                    options: Box::new(options.options),
                    conflict,
                });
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
            let scope = BindScope::from_schema(None, &input.schema());
            let order = ast::OrderBy::Expressions(order_by);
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
        .map(|(from, to)| align_expr_to_field(goose_ir::col_ref(from), to))
        .collect::<Result<_, _>>()?;
    Ok(LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema: schema.with_global_ids(),
    })
}

fn bind_declared_schema(
    source: &CreateSource,
    partition_columns: &[ColumnDef],
    options: &mut EtlOptionBuilder,
) -> exn::Result<Option<Schema>, SqlError> {
    let columns = match source {
        CreateSource::Columns(cols) | CreateSource::Query(_, Some(cols)) => cols.as_slice(),
        CreateSource::Query(_, None) | CreateSource::Clone { .. } => return Ok(None),
    };
    let mut fields = Vec::new();
    let mut seen_partitions = HashSet::new();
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

fn bind_single_column_def(col: &ColumnDef) -> exn::Result<Field, SqlError> {
    let (data_type, _) = bind_column_type(&col.data_type)?;
    Ok(Field::new(
        declared_name(&col.name),
        data_type,
        col.nullable,
    ))
}
