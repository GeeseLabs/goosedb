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

use super::align_expr_to_field;
use super::options::EtlOptionBuilder;
use super::options::normalize_partition_cols;
use crate::binder::InsertCsvHint;
use crate::binder::SinkTableTarget;
use crate::binder::SqlBinder;
use crate::binder::SqlStatement;
use crate::binder::declared_name;
use crate::binder::expr::object_name_str;
use crate::binder::scope::BindScope;
use crate::binder::scope::IdentRef;
use crate::binder::scope::ident_parts;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::ObjectName;
use crate::syntax::ast::OptionAtom;
use crate::syntax::ast::OptionValue;
use crate::syntax::ast::SqlOption;

pub(super) enum InsertColumns<'a> {
    List(&'a [ObjectName]),
    ByName(&'static str),
}

impl SqlBinder<'_> {
    pub(in crate::binder) fn bind_delete(
        &mut self,
        name: &ObjectName,
        alias: Option<&ast::Ident>,
        selection: Option<&ast::Expr>,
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
        let mut scope = BindScope::from_scan_schema(Some(qualifier), &scan.schema(), visible_len);
        scope.cols.truncate(visible_len);
        if alias.is_none() && name.0.len() > 1 {
            let folded = table_name != object_name_str(name);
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

    pub(in crate::binder) fn bind_insert(
        &mut self,
        name: &ObjectName,
        columns: &[ObjectName],
        by_name: bool,
        source: &ast::Query,
        overwrite: bool,
        options: Vec<SqlOption>,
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
                        && matches!(option.value, OptionValue::Scalar(OptionAtom::String(..))))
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
                Some(InsertCsvHint::ByName(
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
                    let col_name = object_name_str(col);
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
                all_found.then_some(InsertCsvHint::ByPosition(positional))
            } else {
                Some(InsertCsvHint::ByPosition(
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

    pub(super) fn resolve_insert_target(
        &self,
        name: &str,
    ) -> exn::Result<SinkTableTarget, SqlError> {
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

    pub(super) fn plan_insert_into(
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

fn is_passthrough_select_star(query: &ast::Query) -> bool {
    if query.with.is_some() {
        return false;
    }
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        return false;
    };
    if select.from.len() != 1
        || !select.from[0].joins.is_empty()
        || !matches!(select.group_by, ast::GroupByExpr::Expressions(ref exprs) if exprs.is_empty())
        || select.having.is_some()
        || select.projection.len() != 1
    {
        return false;
    }
    if !matches!(
        &select.from[0].relation,
        ast::TableFactor::Table {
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
        ast::SelectItem::Wildcard(opts)
            if opts.columns_pattern.is_none()
                && opts.opt_ilike.is_none()
                && opts.opt_exclude.is_empty()
                && opts.opt_except.is_empty()
                && opts.opt_replace.is_empty()
                && opts.opt_rename.is_empty()
    )
}
