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

//! Changes one `ALTER TABLE` statement applies to a table's metadata.

use std::collections::BTreeMap;

use crate::DataType;
use crate::Field;
use crate::PartitionTransform;
use crate::Schema;
use crate::plan::IcebergTemporalType;

/// A column name as written. An unquoted name is folded to lowercase and matches columns
/// regardless of ASCII case.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnName {
    pub name: String,
    pub quoted: bool,
}

impl ColumnName {
    pub fn matches(&self, column: &str) -> bool {
        if self.quoted {
            self.name == column
        } else {
            self.name.eq_ignore_ascii_case(column)
        }
    }
}

/// The declared type of a column. `temporal` separates types that share an execution type.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnType {
    pub data_type: DataType,
    pub temporal: Option<IcebergTemporalType>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnChange {
    Type(ColumnType),
    DropNotNull,
    Comment(String),
}

/// One metadata change. No variant rewrites data files.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableChange {
    AddColumn {
        name: ColumnName,
        ty: ColumnType,
        comment: Option<String>,
        if_not_exists: bool,
    },
    DropColumn {
        name: ColumnName,
        if_exists: bool,
    },
    RenameColumn {
        name: ColumnName,
        new_name: ColumnName,
    },
    AlterColumn {
        name: ColumnName,
        change: ColumnChange,
    },
    SetProperties(BTreeMap<String, String>),
    UnsetProperties {
        keys: Vec<String>,
        if_exists: bool,
    },
    AddPartitionField {
        column: ColumnName,
        transform: PartitionTransform,
        /// The transform and column name the field when absent.
        name: Option<ColumnName>,
    },
    DropPartitionField(ColumnName),
}

impl TableChange {
    /// Applies the change to the columns that queries see. A change that the table's metadata
    /// would reject, such as one to an unknown column, leaves `schema` as it is.
    pub fn apply_to_schema(&self, schema: &mut Schema) {
        // As the catalog does: an exact spelling wins, otherwise the match must be unique.
        let position = |schema: &Schema, name: &ColumnName| {
            let fields = &schema.fields;
            let exact = fields.iter().position(|field| field.name == name.name);
            exact.or_else(|| {
                let mut matches = (0..fields.len()).filter(|&i| name.matches(&fields[i].name));
                matches.next().filter(|_| matches.next().is_none())
            })
        };
        match self {
            Self::AddColumn { name, ty, .. } => {
                if !schema.fields.iter().any(|field| name.matches(&field.name)) {
                    let field = Field::new(name.name.clone(), ty.data_type.clone(), true);
                    schema.fields.push(field);
                }
            }
            Self::DropColumn { name, .. } => {
                if let Some(index) = position(schema, name) {
                    schema.fields.remove(index);
                }
            }
            Self::RenameColumn { name, new_name } => {
                if let Some(index) = position(schema, name) {
                    let fields = &schema.fields;
                    let taken =
                        (0..fields.len()).any(|i| i != index && new_name.matches(&fields[i].name));
                    if !taken {
                        schema.fields[index].name = new_name.name.clone();
                    }
                }
            }
            Self::AlterColumn { name, change } => {
                let Some(index) = position(schema, name) else {
                    return;
                };
                match change {
                    ColumnChange::Type(ty) => schema.fields[index].data_type = ty.data_type.clone(),
                    ColumnChange::DropNotNull => schema.fields[index].nullable = true,
                    ColumnChange::Comment(_) => {}
                }
            }
            Self::SetProperties(_)
            | Self::UnsetProperties { .. }
            | Self::AddPartitionField { .. }
            | Self::DropPartitionField(_) => {}
        }
    }
}
