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

//! Binding of `ALTER TABLE` and schema DDL. The table's metadata resolves column names when
//! the change is applied, so a concurrent schema change cannot redirect it.

use std::collections::BTreeMap;

use goose_ir::ColumnChange;
use goose_ir::ColumnName;
use goose_ir::ColumnType;
use goose_ir::TableChange;

use super::SqlBinder;
use super::SqlStatement;
use super::declared_name;
use super::etl::bind_column_type;
use super::etl_options::is_null;
use crate::error::SqlError;
use crate::syntax::ast::Ident;
use crate::syntax::ast::ObjectName;
use crate::syntax::ddl::AlterAction;
use crate::syntax::ddl::ColumnAction;
use crate::syntax::ddl::OptionValue;
use crate::syntax::ddl::ParsedAlterTable;
use crate::syntax::ddl::SqlOption;
use crate::syntax::from_parser_partition_transform;

impl SqlBinder<'_> {
    pub(super) fn bind_alter_table(
        &self,
        alter: ParsedAlterTable,
    ) -> exn::Result<SqlStatement, SqlError> {
        let name = self.resolve_table_reference(&alter.table)?;
        if name.is_empty() {
            exn::bail!(SqlError::invalid_sql("ALTER TABLE requires a table name"));
        }
        self.provider.validate_table_write(&name, false)?;
        let change = match alter.action {
            AlterAction::RenameTable(new_name) => {
                return Ok(SqlStatement::RenameTable {
                    name,
                    new_name: declared_parts(&new_name)?,
                });
            }
            AlterAction::AddColumn {
                column,
                comment,
                if_not_exists,
            } => {
                if !column.nullable {
                    exn::bail!(
                        SqlError::invalid_sql(
                            "ADD COLUMN cannot be NOT NULL because existing rows have no value for it"
                        )
                        .with_span(column.name.span)
                    );
                }
                TableChange::AddColumn {
                    name: column_name(&column.name)?,
                    ty: column_type(&column.data_type)?,
                    comment: comment.filter(|text| !text.is_empty()),
                    if_not_exists,
                }
            }
            AlterAction::DropColumn { name, if_exists } => TableChange::DropColumn {
                name: column_name(&name)?,
                if_exists,
            },
            AlterAction::RenameColumn { name, new_name } => TableChange::RenameColumn {
                name: column_name(&name)?,
                new_name: column_name(&new_name)?,
            },
            AlterAction::AlterColumn { name, change } => TableChange::AlterColumn {
                name: column_name(&name)?,
                change: match change {
                    ColumnAction::Type(ty) => ColumnChange::Type(column_type(&ty)?),
                    ColumnAction::DropNotNull => ColumnChange::DropNotNull,
                    ColumnAction::Comment(text) => ColumnChange::Comment(text),
                    ColumnAction::SetNotNull(span) => exn::bail!(
                        SqlError::invalid_sql(
                            "SET NOT NULL is not supported; Iceberg does not allow an optional column to become required"
                        )
                        .with_span(span)
                    ),
                },
            },
            AlterAction::SetProperties(options) => {
                TableChange::SetProperties(properties(options)?)
            }
            AlterAction::UnsetProperties { keys, if_exists } => TableChange::UnsetProperties {
                keys: property_keys(keys)?,
                if_exists,
            },
            AlterAction::AddPartitionField { field, name } => TableChange::AddPartitionField {
                column: column_name(&field.column)?,
                transform: from_parser_partition_transform(field.transform),
                name: name.as_ref().map(column_name).transpose()?,
            },
            AlterAction::DropPartitionField(name) => {
                TableChange::DropPartitionField(column_name(&name)?)
            }
        };
        Ok(SqlStatement::AlterTable {
            name,
            change: Box::new(change),
        })
    }
}

/// Unquoted parts of a declared name fold to lowercase.
pub(super) fn declared_parts(name: &ObjectName) -> exn::Result<Vec<String>, SqlError> {
    let parts: Vec<_> = name.0.iter().map(declared_name).collect();
    if let Some(index) = parts.iter().position(String::is_empty) {
        exn::bail!(
            SqlError::invalid_sql("Object names cannot be empty").with_span(name.0[index].span)
        );
    }
    Ok(parts)
}

fn column_name(ident: &Ident) -> exn::Result<ColumnName, SqlError> {
    if ident.value.is_empty() {
        exn::bail!(SqlError::invalid_sql("Column names cannot be empty").with_span(ident.span));
    }
    Ok(ColumnName {
        name: declared_name(ident),
        quoted: ident.quote_style.is_some(),
    })
}

fn column_type(ty: &crate::syntax::ast::DataType) -> exn::Result<ColumnType, SqlError> {
    let (data_type, temporal) = bind_column_type(ty).map_err(|e| SqlError::at_span(e, ty.span))?;
    Ok(ColumnType {
        data_type,
        temporal,
    })
}

fn properties(options: Vec<SqlOption>) -> exn::Result<BTreeMap<String, String>, SqlError> {
    let mut entries = BTreeMap::new();
    for option in options {
        let key = option.key_text().into_owned();
        if is_null(&option.value) {
            exn::bail!(
                SqlError::invalid_sql("Use UNSET TBLPROPERTIES to remove a table property")
                    .with_span(option.span)
            );
        }
        let OptionValue::Scalar(value) = option.value else {
            exn::bail!(
                SqlError::invalid_sql("Table property requires a scalar value")
                    .with_span(option.span)
            );
        };
        if entries.insert(key.clone(), value.into_text()).is_some() {
            exn::bail!(
                SqlError::invalid_sql(format!("Duplicate table property '{key}'"))
                    .with_span(option.span)
            );
        }
    }
    if entries.is_empty() {
        exn::bail!(SqlError::invalid_sql(
            "SET TBLPROPERTIES requires at least one property"
        ));
    }
    Ok(entries)
}

fn property_keys(
    keys: Vec<(String, goose_parser::SourceSpan)>,
) -> exn::Result<Vec<String>, SqlError> {
    let mut names = Vec::with_capacity(keys.len());
    for (key, span) in keys {
        if names.contains(&key) {
            exn::bail!(
                SqlError::invalid_sql(format!("Duplicate table property '{key}'")).with_span(span)
            );
        }
        names.push(key);
    }
    if names.is_empty() {
        exn::bail!(SqlError::invalid_sql(
            "UNSET TBLPROPERTIES requires at least one property"
        ));
    }
    Ok(names)
}
