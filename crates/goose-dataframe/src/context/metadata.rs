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

use std::sync::Arc;

use goose_io::MemoryTableSource;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::SessionContext;
use super::ddl::ddl_status_schema;
use crate::error::DataFrameError;

impl SessionContext {
    /// Returns a bound statement's result schema without executing it.
    pub fn describe_statement_schema(
        &self,
        statement: &SqlStatement,
    ) -> exn::Result<Schema, DataFrameError> {
        let _context = self.enter_context();
        Ok(match statement {
            SqlStatement::Context(statement) => statement.result_schema(),
            SqlStatement::Query(plan) => plan.schema(),
            SqlStatement::Sink { .. } => goose_ir::SinkSpec::output_schema(),
            SqlStatement::LoadSample(_) => goose_sql::load_sample_result_schema(),
            SqlStatement::Explain { .. } => Schema::new(vec![goose_ir::Field::new(
                "QUERY PLAN",
                goose_ir::DataType::Utf8,
                false,
            )]),
            SqlStatement::DynamicPivot(_) => exn::bail!(DataFrameError::invalid_sql(
                "The output columns of a dynamic PIVOT require execution"
            )),
            SqlStatement::ShowViews | SqlStatement::ShowTables => self
                .current_mount_tables()
                .map(|statement| statement.result_schema())
                .unwrap_or_else(show_tables_schema),
            SqlStatement::DescribeTable { table_name } => self
                .describe_goose_location(table_name)?
                .map(|(_, schema)| schema)
                .unwrap_or_else(describe_fields_schema),
            SqlStatement::CreateView { .. }
            | SqlStatement::DropView { .. }
            | SqlStatement::CreateTable { .. }
            | SqlStatement::DropTable { .. }
            | SqlStatement::NoOp { .. } => ddl_status_schema(),
        })
    }

    pub(super) fn metadata_batches(
        &self,
        stmt: SqlStatement,
        virtual_table_schema: impl FnOnce(&str) -> Option<Schema>,
    ) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
        match stmt {
            SqlStatement::ShowViews => self.build_show_tables_batch(true),
            SqlStatement::ShowTables => self.build_show_tables_batch(false),
            SqlStatement::DescribeTable { table_name } => {
                if super::is_information_schema_table(&table_name) {
                    let view = super::InformationView::named(&table_name).ok_or_else(|| {
                        DataFrameError::table_not_found(self.missing_table_message(&table_name))
                    })?;
                    return describe_fields_batch(&view.schema(), &[]);
                }
                if let Some(schema) = virtual_table_schema(&table_name) {
                    return describe_fields_batch(&schema, &[]);
                }
                self.build_describe_table_batch(&table_name)
            }
            _ => unreachable!("expected a metadata statement"),
        }
    }

    fn current_mount_tables(&self) -> Option<goose_sql::ContextStatement> {
        Some(goose_sql::ContextStatement::ShowTablesFrom {
            database: self.runtime.database()?.to_owned(),
            namespace: self.runtime.namespace().map(str::to_owned),
        })
    }

    fn build_show_tables_batch(
        &self,
        views_only: bool,
    ) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
        let mut registered = self.registered_catalog();
        if views_only {
            registered.clear();
        }
        if let Some(
            ref statement @ goose_sql::ContextStatement::ShowTablesFrom {
                ref database,
                ref namespace,
            },
        ) = self.current_mount_tables()
        {
            let schema = statement.result_schema();
            if views_only {
                let super::SqlOutput::Rows {
                    batches, schema, ..
                } = self.read_context_statement(&goose_sql::ContextStatement::ShowViewsFrom {
                    database: database.clone(),
                    namespace: namespace.clone(),
                })?
                else {
                    unreachable!()
                };
                return Ok((batches, schema));
            }
            let mut tables: std::collections::BTreeMap<_, _> = self
                .list_mounted_tables(database, namespace.as_deref())
                .map_err(DataFrameError::from_io)?
                .into_iter()
                .collect();
            for name in registered
                .keys()
                .chain(self.views().map(|(name, _)| name))
                .filter(|name| self.visible_table(name))
            {
                if let Some((mount, ns, leaf)) = self.runtime_mount_for_table(name)
                    && mount.alias == *database
                    && ns == namespace.as_deref()
                    && name != leaf
                    && tables.contains_key(leaf)
                    && let Ok(Some(resolved)) = self.inspect_mount_table(database, ns, leaf, name)
                    && self.registration_matches_mount(name, database, &resolved)
                {
                    continue;
                }
                tables.entry(name.clone()).or_default();
            }
            let rows = tables
                .into_iter()
                .map(|(name, namespace)| {
                    vec![
                        ScalarValue::Utf8(name),
                        ScalarValue::Utf8(namespace.replace('\x1f', ".")),
                    ]
                })
                .collect();
            let super::SqlOutput::Rows {
                batches, schema, ..
            } = super::runtime::context_rows(schema, rows)?
            else {
                unreachable!("SHOW TABLES returns rows")
            };
            return Ok((batches, schema));
        }
        let schema = show_tables_schema();
        let mut names: Vec<&String> = registered
            .keys()
            .chain(self.views().map(|(name, _)| name))
            .filter(|name| self.visible_table(name))
            .collect();
        names.sort();
        let mut t_names = Vec::with_capacity(names.len());
        let mut kinds = Vec::with_capacity(names.len());
        let mut locs = Vec::with_capacity(names.len());
        let mut rows_col = Vec::with_capacity(names.len());
        let mut bytes_col = Vec::with_capacity(names.len());
        for name in names {
            if self.view_schema(name).is_some() {
                t_names.push(ScalarValue::Utf8(name.clone()));
                kinds.push(ScalarValue::Utf8("view".into()));
                locs.push(ScalarValue::Utf8(String::new()));
                rows_col.push(ScalarValue::Null(goose_ir::DataType::Int64));
                bytes_col.push(ScalarValue::Null(goose_ir::DataType::Int64));
                continue;
            }
            let src = &registered[name];
            let target = self.registered_target(name);
            let kind = match target.as_ref().map(|t| &t.format) {
                Some(SinkFormat::Custom(driver)) => driver.as_ref(),
                Some(SinkFormat::Memory) if src.as_any().is::<MemoryTableSource>() => "temp",
                _ => goose_io::source_format_name(src.as_ref()),
            };
            let loc = target
                .as_ref()
                .map(|t| t.path.as_str())
                .or_else(|| self.external_locations(name)?.first().map(String::as_str))
                .map(goose_io::redact_uri)
                .unwrap_or_else(|| {
                    if kind == "memory" {
                        "memory://".into()
                    } else {
                        String::new()
                    }
                });
            t_names.push(goose_ir::ScalarValue::Utf8(name.clone()));
            kinds.push(goose_ir::ScalarValue::Utf8(kind.to_string()));
            locs.push(goose_ir::ScalarValue::Utf8(loc));
            rows_col.push(
                src.estimated_row_count()
                    .map(goose_ir::stats::Estimate::costing_value)
                    .map(|v| goose_ir::ScalarValue::Int64(v as i64))
                    .unwrap_or(goose_ir::ScalarValue::Null(goose_ir::DataType::Int64)),
            );
            bytes_col.push(
                src.estimated_size_bytes()
                    .map(|v| goose_ir::ScalarValue::Int64(v as i64))
                    .unwrap_or(goose_ir::ScalarValue::Null(goose_ir::DataType::Int64)),
            );
        }
        let n = t_names.len();
        let batch =
            row_vector_from_columns(&schema, &[t_names, kinds, locs, rows_col, bytes_col], n)?;
        Ok((if n > 0 { vec![batch] } else { Vec::new() }, schema))
    }

    /// Describes the columns in a single-table `.goose` file.
    pub fn describe_goose_location(
        &self,
        location: &str,
    ) -> exn::Result<Option<(Vec<RowVector>, Schema)>, DataFrameError> {
        let _context = self.enter_context();
        if !goose_io::goose_db::is_goose_location(location) || self.catalog.contains_key(location) {
            return Ok(None);
        }
        let credentials = self
            .credentials_for_location(location)
            .map_err(DataFrameError::from_io)?;
        let file = goose_io::GooseFile::open_location(location, credentials)
            .map_err(DataFrameError::from_io)?;
        let fields = vec![
            goose_ir::Field::new("column_name", goose_ir::DataType::Utf8, false),
            goose_ir::Field::new("data_type", goose_ir::DataType::Utf8, false),
            goose_ir::Field::new("nullable", goose_ir::DataType::Boolean, false),
            goose_ir::Field::new("partition_key", goose_ir::DataType::Boolean, false),
        ];
        let table_schema = file.schema();
        let rows = table_schema.len();
        let schema = Schema::new(fields);
        let mut columns = vec![Vec::with_capacity(rows); schema.len()];
        for field in &table_schema.fields {
            columns[0].push(ScalarValue::Utf8(field.name.clone()));
            columns[1].push(ScalarValue::Utf8(format_ir_data_type(&field.data_type)));
            columns[2].push(ScalarValue::Boolean(field.nullable));
            columns[3].push(ScalarValue::Boolean(false));
        }
        let batch = row_vector_from_columns(&schema, &columns, rows)?;
        Ok(Some((
            if rows == 0 { Vec::new() } else { vec![batch] },
            schema,
        )))
    }

    fn build_describe_table_batch(
        &self,
        table_name: &str,
    ) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
        if let Some(schema) = self.workspace_view_schema(table_name) {
            return describe_fields_batch(schema, &[]);
        }
        if let Some(plan) = self.dynamic_view(table_name)? {
            return describe_fields_batch(&plan.schema(), &[]);
        }
        if let Some(output) = self.describe_goose_location(table_name)? {
            return Ok(output);
        }
        let matched = self
            .registered_source(table_name)
            .map(|s| (table_name.to_owned(), s));
        let (canonical, src) = match matched {
            Some(pair) => pair,
            None => match self
                .resolve_adhoc_uri_source_checked(table_name)
                .map_err(DataFrameError::from_io)?
            {
                Some(s) => (table_name.to_owned(), s),
                None => {
                    if let Some((parent, suffix)) = table_name.rsplit_once('.')
                        && let Some(meta_kind) = goose_io::IcebergMetadataTable::parse(suffix)
                    {
                        let parent_src = match self.registered_source(parent) {
                            Some(source) => Some(source),
                            None => self
                                .mounted_table(parent)
                                .map_err(DataFrameError::from_io)?,
                        };
                        if let Some(src) = parent_src {
                            if src
                                .as_any()
                                .downcast_ref::<goose_io::IcebergTableSource>()
                                .is_some()
                            {
                                return describe_fields_batch(&meta_kind.schema(), &[]);
                            }
                            exn::bail!(DataFrameError::invalid_sql(format!(
                                "Iceberg metadata table '{}' requires an Iceberg table",
                                meta_kind.as_str()
                            )));
                        }
                    }
                    exn::bail!(DataFrameError::table_not_found(
                        self.missing_table_message(table_name)
                    ))
                }
            },
        };
        let mut part_cols: Vec<String> = self
            .sink_target(&canonical)
            .map(|t| t.partition_by)
            .unwrap_or_default();
        if part_cols.is_empty() {
            part_cols = goose_io::source_partition_columns(src.as_ref());
        }
        describe_fields_batch(src.schema(), &part_cols)
    }
}

pub fn format_ir_data_type(dt: &goose_ir::DataType) -> String {
    match dt {
        goose_ir::DataType::Boolean => "BOOLEAN".into(),
        goose_ir::DataType::Int8 => "TINYINT".into(),
        goose_ir::DataType::Int16 => "SMALLINT".into(),
        goose_ir::DataType::UInt8 => "UINT8".into(),
        goose_ir::DataType::UInt16 => "UINT16".into(),
        goose_ir::DataType::UInt32 => "UINT32".into(),
        goose_ir::DataType::UInt64 => "UINT64".into(),
        goose_ir::DataType::Binary => "BINARY".into(),
        goose_ir::DataType::Int32 => "INTEGER".into(),
        goose_ir::DataType::Int64 => "BIGINT".into(),
        goose_ir::DataType::Float32 => "REAL".into(),
        goose_ir::DataType::Float64 => "DOUBLE".into(),
        goose_ir::DataType::Utf8 => "VARCHAR".into(),
        goose_ir::DataType::Variant => "VARIANT".into(),
        goose_ir::DataType::Decimal(p, s) => format!("DECIMAL({p},{s})"),
        goose_ir::DataType::Date32 => "DATE".into(),
        goose_ir::DataType::TimestampMicros => "TIMESTAMP".into(),
        goose_ir::DataType::Null => "NULL".into(),
    }
}

fn show_tables_schema() -> Schema {
    Schema::new(vec![
        goose_ir::Field::new("table_name", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("kind", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("location", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("estimated_rows", goose_ir::DataType::Int64, true),
        goose_ir::Field::new("estimated_bytes", goose_ir::DataType::Int64, true),
    ])
}

fn describe_fields_schema() -> Schema {
    Schema::new(vec![
        goose_ir::Field::new("column_name", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("data_type", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("nullable", goose_ir::DataType::Boolean, false),
        goose_ir::Field::new("partition_key", goose_ir::DataType::Boolean, false),
    ])
}

fn describe_fields_batch(
    tbl_schema: &Schema,
    part_cols: &[String],
) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
    let out_schema = describe_fields_schema();
    let mut col_names = Vec::with_capacity(tbl_schema.len());
    let mut types = Vec::with_capacity(tbl_schema.len());
    let mut nulls = Vec::with_capacity(tbl_schema.len());
    let mut pkeys = Vec::with_capacity(tbl_schema.len());
    for f in tbl_schema.fields() {
        col_names.push(goose_ir::ScalarValue::Utf8(f.name.clone()));
        types.push(goose_ir::ScalarValue::Utf8(format_ir_data_type(
            &f.data_type,
        )));
        nulls.push(goose_ir::ScalarValue::Boolean(f.nullable));
        let is_part = part_cols.contains(&f.name);
        pkeys.push(goose_ir::ScalarValue::Boolean(is_part));
    }
    let n = col_names.len();
    let batch = row_vector_from_columns(&out_schema, &[col_names, types, nulls, pkeys], n)?;
    Ok((if n > 0 { vec![batch] } else { Vec::new() }, out_schema))
}

pub(crate) fn row_vector_from_columns(
    schema: &Schema,
    columns: &[Vec<ScalarValue>],
    num_rows: usize,
) -> exn::Result<RowVector, DataFrameError> {
    let cols = schema
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, values)| {
            Vector::from_scalars(&field.data_type, values).map_err(DataFrameError::from_vector)
        })
        .collect::<exn::Result<Vec<_>, _>>()?;
    RowVector::new_with_rows(Arc::new(schema.clone()), cols, num_rows)
        .map_err(DataFrameError::from_vector)
}

#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub fn describe_fields_batch_for_test(
    schema: &Schema,
    partition_by: &[String],
) -> exn::Result<(Vec<RowVector>, Schema), DataFrameError> {
    describe_fields_batch(schema, partition_by)
}
