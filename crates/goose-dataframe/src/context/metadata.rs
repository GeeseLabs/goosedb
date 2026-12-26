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

use goose_ir::ScalarValue;
use goose_ir::Schema;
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
            SqlStatement::Context(statement) => {
                goose_sql::context_statement_result_schema(statement)
            }
            SqlStatement::Query(plan) => plan.schema(),
            SqlStatement::Sink { .. } => goose_ir::SinkSpec::output_schema(),
            SqlStatement::LoadSample(_) => goose_sql::load_sample_result_schema(),
            SqlStatement::Explain { .. }
            | SqlStatement::Delete {
                explain: Some(_), ..
            }
            | SqlStatement::Update {
                explain: Some(_), ..
            }
            | SqlStatement::Merge {
                explain: Some(_), ..
            } => Schema::new(vec![goose_ir::Field::new(
                "plan",
                goose_ir::DataType::Utf8,
                false,
            )]),
            SqlStatement::Delete { explain: None, .. }
            | SqlStatement::Update { explain: None, .. }
            | SqlStatement::Merge { explain: None, .. } => ddl_status_schema(),
            SqlStatement::DynamicPivot(_) => exn::bail!(DataFrameError::invalid_sql(
                "The output columns of a dynamic PIVOT require execution"
            )),
            SqlStatement::ShowViews => show_views_schema(),
            SqlStatement::ShowTables => show_tables_schema(),
            SqlStatement::DescribeTable { table_name } => self
                .describe_goose_location(table_name)?
                .map(|(_, schema)| schema)
                .unwrap_or_else(describe_fields_schema),
            SqlStatement::CreateView { .. }
            | SqlStatement::DropView { .. }
            | SqlStatement::CreateTable { .. }
            | SqlStatement::CloneTable { .. }
            | SqlStatement::DropTable { .. }
            | SqlStatement::CreateSchema { .. }
            | SqlStatement::DropSchema { .. }
            | SqlStatement::AlterTable { .. }
            | SqlStatement::RenameTable { .. }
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
        registered.retain(|name, source| {
            self.check_registered_source_policy(name, source.as_ref())
                .is_ok()
        });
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
            let schema = goose_sql::context_statement_result_schema(statement);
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
                tables
                    .entry(name.clone())
                    .or_insert_with(|| namespace.clone().unwrap_or_else(|| "default".to_owned()));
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
        if views_only {
            let schema = show_views_schema();
            let mut names: Vec<&String> = self
                .views()
                .map(|(name, _)| name)
                .filter(|name| self.visible_table(name))
                .collect();
            names.sort();
            let rows = names
                .into_iter()
                .map(|name| {
                    vec![
                        ScalarValue::Utf8(name.clone()),
                        ScalarValue::Utf8("default".into()),
                    ]
                })
                .collect();
            let super::SqlOutput::Rows {
                batches, schema, ..
            } = super::runtime::context_rows(schema, rows)?
            else {
                unreachable!("SHOW VIEWS returns rows")
            };
            return Ok((batches, schema));
        }
        let schema = show_tables_schema();
        let mut names: Vec<&String> = registered
            .keys()
            .filter(|name| self.is_memory_catalog_table(name))
            .chain(self.views().map(|(name, _)| name))
            .filter(|name| self.visible_table(name))
            .collect();
        names.sort();
        names.dedup();
        let rows = names
            .into_iter()
            .map(|name| {
                vec![
                    ScalarValue::Utf8(name.clone()),
                    ScalarValue::Utf8("default".into()),
                ]
            })
            .collect();
        let super::SqlOutput::Rows {
            batches, schema, ..
        } = super::runtime::context_rows(schema, rows)?
        else {
            unreachable!("SHOW TABLES returns rows")
        };
        Ok((batches, schema))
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
            self.check_view_sources_policy(table_name)
                .map_err(DataFrameError::from_io)?;
            return describe_fields_batch(schema, &[]);
        }
        if let Some(plan) = self.dynamic_view(table_name)? {
            self.check_view_sources_policy(table_name)
                .map_err(DataFrameError::from_io)?;
            return describe_fields_batch(&plan.schema(), &[]);
        }
        if let Some(output) = self.describe_goose_location(table_name)? {
            return Ok(output);
        }
        let matched = self
            .registered_source(table_name)
            .map(|s| (table_name.to_owned(), s));
        let (canonical, src) = match matched {
            Some((canonical, src)) => {
                self.check_registered_source_policy(&canonical, src.as_ref())
                    .map_err(DataFrameError::from_io)?;
                (canonical, src)
            }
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
                            Some(source) => {
                                self.check_registered_source_policy(parent, source.as_ref())
                                    .map_err(DataFrameError::from_io)?;
                                Some(source)
                            }
                            None => self
                                .mounted_table(parent)
                                .map_err(DataFrameError::from_io)?,
                        };
                        if let Some(src) = parent_src {
                            self.check_registered_source_policy(parent, src.as_ref())
                                .map_err(DataFrameError::from_io)?;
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
    dt.sql_name()
}

fn show_tables_schema() -> Schema {
    Schema::new(vec![
        goose_ir::Field::new("table_name", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("schema_name", goose_ir::DataType::Utf8, false),
    ])
}

fn show_views_schema() -> Schema {
    Schema::new(vec![
        goose_ir::Field::new("view_name", goose_ir::DataType::Utf8, false),
        goose_ir::Field::new("schema_name", goose_ir::DataType::Utf8, false),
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
