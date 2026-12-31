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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SinkFormat;
use goose_ir::SinkSpec;
use goose_ir::SinkWriteMode;
use goose_ir::TableScanSpec;
use goose_ir::cast;

use crate::binder::InsertCsvHint;
use crate::binder::SinkTableTarget;
use crate::binder::SqlBinder;
use crate::binder::SqlStatement;
use crate::binder::declared_name;
use crate::binder::etl::align_expr_to_field;
use crate::binder::etl::options::EtlOptionBuilder;
use crate::binder::etl::options::normalize_partition_cols;
use crate::binder::expr::object_name_str;
use crate::binder::scan::PreparedSeries;
use crate::binder::scan::series_table_function;
use crate::binder::scope::BindScope;
use crate::binder::scope::IdentRef;
use crate::binder::scope::exact_relation_name;
use crate::binder::scope::ident_parts;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::JoinConstraint;
use crate::syntax::ast::MergeAction;
use crate::syntax::ast::MergeClause;
use crate::syntax::ast::ObjectName;
use crate::syntax::ast::OptionAtom;
use crate::syntax::ast::OptionValue;
use crate::syntax::ast::SqlOption;
use crate::syntax::ast::TableWithJoins;
use crate::syntax::ast::UpdateAssignment;

struct DmlTargetScan {
    table_name: String,
    base_schema: Schema,
    file_col: String,
    pos_col: String,
    row_id_col: Option<String>,
    file_field: Field,
    pos_field: Field,
    row_id_field: Option<Field>,
    scan: LogicalPlan,
    scope: BindScope,
}

pub(crate) enum InsertColumns<'a> {
    List(&'a [ObjectName]),
    ByName(&'static str),
}

impl SqlBinder<'_> {
    fn build_dml_target_scan(
        &self,
        name: &ObjectName,
        alias: Option<&ast::Ident>,
        op_name: &str,
        include_row_id: bool,
    ) -> exn::Result<DmlTargetScan, SqlError> {
        self.provider.validate_source_read()?;
        let table_name = self.resolve_table_reference(name)?;
        let target = self.resolve_insert_target(&table_name)?;
        if target.format != SinkFormat::Iceberg {
            exn::bail!(SqlError::invalid_sql(format!(
                "Table '{table_name}' (format '{}') does not support row-level {op_name}",
                target.format.as_str()
            )));
        }
        let base_schema = self
            .provider
            .table_schema_checked(&table_name)?
            .ok_or_else(|| {
                SqlError::table_not_found(crate::IcebergMetadataTable::attach_lookup_hint(
                    self.provider.missing_table_message(&table_name),
                    &table_name,
                ))
            })?;
        let visible_len = base_schema.len();
        let mut suffix = 0usize;
        let (file_col, pos_col, row_id_col) = loop {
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
            let r = if suffix == 0 {
                "__goose_dml_row_id".to_owned()
            } else {
                format!("__goose_dml_row_id_{suffix}")
            };
            let collides = |c: &str| {
                base_schema
                    .fields
                    .iter()
                    .any(|fld| fld.name.eq_ignore_ascii_case(c))
            };
            if !collides(&f) && !collides(&p) && (!include_row_id || !collides(&r)) {
                break (f, p, include_row_id.then_some(r));
            }
            suffix += 1;
        };

        let mut scan_fields = base_schema.fields.to_vec();
        scan_fields.push(Field::new(&file_col, DataType::Utf8, false));
        scan_fields.push(Field::new(&pos_col, DataType::Int64, false));
        if let Some(ref rid) = row_id_col {
            scan_fields.push(Field::new(rid, DataType::Int64, true));
        }
        let scan_schema = Schema::new(scan_fields).with_global_ids();
        let file_field = scan_schema.field(visible_len).clone();
        let pos_field = scan_schema.field(visible_len + 1).clone();
        let row_id_field = row_id_col
            .as_ref()
            .map(|_| scan_schema.field(visible_len + 2).clone());

        let qualifier = alias
            .map(declared_name)
            .unwrap_or_else(|| table_name.clone());
        let scan = LogicalPlan::TableScan(TableScanSpec::new(table_name.clone(), scan_schema));
        let mut scope = BindScope::from_scan_schema(Some(qualifier), &scan.schema(), visible_len);
        if alias.is_none() {
            scope.qualify_relation(&ident_parts(name), table_name != exact_relation_name(name));
        }
        // Keep synthetic locator/lineage columns in `scope` so `scope.schema() == plan.schema()`
        // across all Join/Subquery/Decorrelate/Reorder passes while making them unresolvable by
        // user SQL expressions (`qualified_only: true` + empty `qualifier_parts`).
        for col in &mut scope.cols[visible_len..] {
            col.qualified_only = true;
            col.hidden = true;
            col.qualifier_parts.clear();
            col.qualifier_suffixes = false;
        }
        Ok(DmlTargetScan {
            table_name,
            base_schema,
            file_col,
            pos_col,
            row_id_col,
            file_field,
            pos_field,
            row_id_field,
            scan,
            scope,
        })
    }

    pub(crate) fn bind_delete(
        &mut self,
        name: &ObjectName,
        alias: Option<&ast::Ident>,
        selection: Option<&ast::Expr>,
    ) -> exn::Result<SqlStatement, SqlError> {
        let target = self.build_dml_target_scan(name, alias, "DELETE", false)?;
        let filtered = if let Some(pred) = selection {
            self.bind_where_filter(target.scan, pred, &target.scope, &Default::default())
                .map_err(|err| SqlError::at_span(err, pred.span))?
        } else {
            target.scan
        };

        let file_id = target
            .file_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator file column ID"))?;
        let pos_id = target
            .pos_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator pos column ID"))?;
        let proj_exprs = vec![
            Expr::Column {
                id: file_id,
                qualifier: None,
                name: target.file_field.name.clone(),
                data_type: DataType::Utf8,
            },
            Expr::Column {
                id: pos_id,
                qualifier: None,
                name: target.pos_field.name.clone(),
                data_type: DataType::Int64,
            },
        ];
        let proj_schema = Schema::new(vec![target.file_field, target.pos_field]);
        let plan = LogicalPlan::Project {
            input: Box::new(filtered),
            exprs: proj_exprs,
            schema: proj_schema,
        };
        Ok(SqlStatement::Delete {
            table: target.table_name,
            file_col: target.file_col,
            pos_col: target.pos_col,
            plan,
            explain: None,
        })
    }

    pub(crate) fn bind_update(
        &mut self,
        name: &ObjectName,
        alias: Option<&ast::Ident>,
        assignments: &[UpdateAssignment],
        from: &[TableWithJoins],
        selection: Option<&ast::Expr>,
    ) -> exn::Result<SqlStatement, SqlError> {
        if assignments.is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "UPDATE requires at least one SET assignment"
            ));
        }
        let target = self.build_dml_target_scan(name, alias, "UPDATE", true)?;
        let target_cols = target.scope.cols[..target.base_schema.len()].to_vec();
        let row_id_col = target
            .row_id_col
            .ok_or_else(|| SqlError::invalid_sql("Missing DML row_id column"))?;
        let row_id_field = target
            .row_id_field
            .ok_or_else(|| SqlError::invalid_sql("Missing DML row_id field"))?;

        let mut acc_plan = target.scan;
        let mut acc_scope = target.scope.clone();
        let reject_right_or_full_join = |joins: &[ast::Join]| -> exn::Result<(), SqlError> {
            for join in joins {
                if matches!(
                    join.join_operator,
                    ast::JoinOperator::Regular {
                        kind: ast::JoinKind::RightOuter | ast::JoinKind::FullOuter,
                        ..
                    }
                ) {
                    exn::bail!(SqlError::invalid_sql(
                        "UPDATE FROM UNNEST/FLATTEN does not support RIGHT or FULL OUTER JOIN"
                    ));
                }
            }
            Ok(())
        };
        for twj in from {
            if crate::binder::join::is_unnest(&twj.relation) {
                reject_right_or_full_join(&twj.joins)?;
                (acc_plan, acc_scope) =
                    self.bind_table_unnest(acc_plan, acc_scope, &twj.relation)?;
                (acc_plan, acc_scope) = self.bind_joins(acc_plan, acc_scope, &twj.joins)?;
                continue;
            }
            if crate::binder::join::is_flatten(&twj.relation) {
                reject_right_or_full_join(&twj.joins)?;
                (acc_plan, acc_scope) =
                    self.bind_table_flatten(acc_plan, acc_scope, &twj.relation)?;
                (acc_plan, acc_scope) = self.bind_joins(acc_plan, acc_scope, &twj.joins)?;
                continue;
            }
            if let Some(series) = series_table_function(&twj.relation) {
                let prepared = self
                    .prepare_series(&series, &acc_scope)
                    .map_err(|err| SqlError::at_span(err, series.span))?;
                if let PreparedSeries::Unnest { expr, uses_left } = prepared
                    && (series.lateral || uses_left || twj.joins.is_empty())
                {
                    reject_right_or_full_join(&twj.joins)?;
                    (acc_plan, acc_scope) = self
                        .bind_series_unnest_join(acc_plan, acc_scope, &series, expr, false, None)?;
                    (acc_plan, acc_scope) = self.bind_joins(acc_plan, acc_scope, &twj.joins)?;
                    continue;
                }
            }
            let is_lat = crate::binder::join::is_lateral(&twj.relation);
            let (r_plan, r_scope) = if is_lat {
                self.outer_scopes.push(acc_scope.clone());
                let bound = self.bind_table_with_joins(twj);
                self.outer_scopes.pop();
                bound?
            } else {
                self.bind_table_with_joins(twj)?
            };
            (acc_plan, acc_scope) =
                self.apply_join(acc_plan, acc_scope, r_plan, r_scope, JoinType::Cross, None)?;
        }

        let filtered = if let Some(pred) = selection {
            self.bind_where_filter(acc_plan, pred, &acc_scope, &Default::default())
                .map_err(|err| SqlError::at_span(err, pred.span))?
        } else {
            acc_plan
        };

        let mut assigned: Vec<Option<Expr>> = vec![None; target.base_schema.len()];
        for assign in assignments {
            let parts = ident_parts(&assign.column);
            let (qual, col_ref) = match parts.as_slice() {
                [leaf] => (None, *leaf),
                [prefix @ .., leaf] => (Some(prefix), *leaf),
                [] => exn::bail!(SqlError::invalid_sql("Empty UPDATE assignment target")),
            };
            let resolved = target
                .scope
                .resolve(qual, col_ref)
                .map_err(|err| err.into_sql_error())?;
            let col_idx = target_cols
                .iter()
                .position(|c| c.id == resolved.id)
                .ok_or_else(|| {
                    SqlError::invalid_sql(format!(
                        "UPDATE target column '{}' not found",
                        col_ref.value
                    ))
                })?;
            if assigned[col_idx].is_some() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate UPDATE assignment to column '{}'",
                    target.base_schema.field(col_idx).name
                )));
            }

            let bound = self
                .bind_expr(&assign.value, &acc_scope)
                .map_err(|err| SqlError::at_span(err, assign.value.span))?;
            crate::binder::query::reject_unnest(&bound, "SET")?;
            if self.contains_aggregate(&bound) {
                exn::bail!(
                    SqlError::invalid_sql("Aggregate functions are not allowed in SET")
                        .with_span(assign.value.span)
                );
            }
            if self.contains_grouping(&bound) {
                exn::bail!(
                    SqlError::invalid_sql("GROUPING is not allowed in SET")
                        .with_span(assign.value.span)
                );
            }
            if self.contains_window(&bound) {
                exn::bail!(
                    SqlError::invalid_sql("Window functions are not allowed in SET")
                        .with_span(assign.value.span)
                );
            }

            let target_field = target.base_schema.field(col_idx);
            if !target_field.nullable && matches!(&bound, Expr::Literal(v) if v.is_null()) {
                exn::bail!(
                    SqlError::invalid_sql(format!(
                        "Cannot assign NULL to NOT NULL column '{}'",
                        target_field.name
                    ))
                    .with_span(assign.value.span)
                );
            }
            let coerced = if matches!(&bound, Expr::Literal(v) if v.is_null()) {
                goose_ir::lit(ScalarValue::Null(target_field.data_type.clone()))
            } else {
                align_expr_to_field(bound, target_field)
                    .map_err(|err| SqlError::at_span(err, assign.value.span))?
            };
            assigned[col_idx] = Some(coerced);
        }

        let file_id = target
            .file_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator file column ID"))?;
        let pos_id = target
            .pos_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator pos column ID"))?;
        let row_id_id = row_id_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator row_id column ID"))?;
        let mut proj_exprs = Vec::with_capacity(3 + target.base_schema.len());
        let mut proj_fields = Vec::with_capacity(3 + target.base_schema.len());
        proj_exprs.push(Expr::Column {
            id: file_id,
            qualifier: None,
            name: target.file_field.name.clone(),
            data_type: DataType::Utf8,
        });
        proj_exprs.push(Expr::Column {
            id: pos_id,
            qualifier: None,
            name: target.pos_field.name.clone(),
            data_type: DataType::Int64,
        });
        proj_exprs.push(Expr::Column {
            id: row_id_id,
            qualifier: None,
            name: row_id_field.name.clone(),
            data_type: DataType::Int64,
        });
        proj_fields.push(target.file_field);
        proj_fields.push(target.pos_field);
        proj_fields.push(row_id_field);

        for (idx, tf) in target.base_schema.fields.iter().enumerate() {
            let expr = match assigned[idx].take() {
                Some(e) => e,
                None => {
                    let src = &target_cols[idx];
                    Expr::Column {
                        id: src.id,
                        qualifier: None,
                        name: src.ir_name.clone(),
                        data_type: src.data_type.clone(),
                    }
                }
            };
            let mut out_field = tf.clone().with_id(goose_ir::next_column_id());
            if expr.nullable(&filtered.schema()) {
                out_field.nullable = true;
            }
            proj_exprs.push(expr);
            proj_fields.push(out_field);
        }

        let plan = LogicalPlan::Project {
            input: Box::new(filtered),
            exprs: proj_exprs,
            schema: Schema::new(proj_fields),
        };
        Ok(SqlStatement::Update {
            table: target.table_name,
            file_col: target.file_col,
            pos_col: target.pos_col,
            row_id_col,
            plan,
            explain: None,
        })
    }

    fn validate_dml_scalar_expr(
        &self,
        expr: &Expr,
        clause_name: &str,
        span: Option<goose_parser::SourceSpan>,
    ) -> exn::Result<(), SqlError> {
        crate::binder::query::reject_unnest(expr, clause_name)?;
        if self.contains_aggregate(expr) {
            exn::bail!(
                SqlError::invalid_sql(format!(
                    "Aggregate functions are not allowed in {clause_name}"
                ))
                .with_span(span)
            );
        }
        if self.contains_grouping(expr) {
            exn::bail!(
                SqlError::invalid_sql(format!("GROUPING is not allowed in {clause_name}"))
                    .with_span(span)
            );
        }
        if self.contains_window(expr) {
            exn::bail!(
                SqlError::invalid_sql(format!("Window functions are not allowed in {clause_name}"))
                    .with_span(span)
            );
        }
        Ok(())
    }

    pub(crate) fn bind_merge(
        &mut self,
        name: &ObjectName,
        alias: Option<&ast::Ident>,
        source: &TableWithJoins,
        on: &ast::Expr,
        clauses: &[MergeClause],
    ) -> exn::Result<SqlStatement, SqlError> {
        if clauses.is_empty() {
            exn::bail!(SqlError::invalid_sql(
                "MERGE requires at least one WHEN clause"
            ));
        }
        let target = self.build_dml_target_scan(name, alias, "MERGE", true)?;
        let base_len = target.base_schema.len();
        let row_id_col = target
            .row_id_col
            .ok_or_else(|| SqlError::invalid_sql("Missing DML row_id column"))?;
        let (src_plan, src_scope) = self.bind_table_with_joins(source)?;
        let src_scope_len = src_scope.cols.len();
        let has_not_matched = clauses.iter().any(|c| !c.matched);
        let join_type = if has_not_matched {
            JoinType::Left
        } else {
            JoinType::Inner
        };
        let (joined_plan, joined_scope) = self.apply_join(
            src_plan,
            src_scope,
            target.scan,
            target.scope,
            join_type,
            Some(&JoinConstraint::On(on.clone())),
        )?;

        let joined_schema = joined_plan.schema();
        let file_field = joined_schema.field(src_scope_len + base_len).clone();
        let pos_field = joined_schema.field(src_scope_len + base_len + 1).clone();
        let row_id_field = joined_schema.field(src_scope_len + base_len + 2).clone();
        let file_id = file_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator file column ID"))?;
        let pos_id = pos_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator pos column ID"))?;
        let row_id_id = row_id_field
            .id
            .bound()
            .ok_or_else(|| SqlError::invalid_sql("Missing locator row_id column ID"))?;
        let file_col_expr = Expr::Column {
            id: file_id,
            qualifier: None,
            name: file_field.name.clone(),
            data_type: DataType::Utf8,
        };
        let pos_col_expr = Expr::Column {
            id: pos_id,
            qualifier: None,
            name: pos_field.name.clone(),
            data_type: DataType::Int64,
        };
        let row_id_col_expr = Expr::Column {
            id: row_id_id,
            qualifier: None,
            name: row_id_field.name.clone(),
            data_type: DataType::Int64,
        };

        let src_only_scope = BindScope::new(joined_scope.cols[..src_scope_len].to_vec());
        let target_only_scope =
            BindScope::new(joined_scope.cols[src_scope_len..src_scope_len + base_len].to_vec());
        let target_cols = &target_only_scope.cols;

        struct BoundMergeClause {
            guard: Expr,
            action_kind: i32,
            col_exprs: Option<Vec<Expr>>,
        }

        let mut bound_clauses = Vec::with_capacity(clauses.len());
        for clause in clauses {
            let match_guard = if clause.matched {
                Expr::IsNotNull(Box::new(file_col_expr.clone()))
            } else {
                Expr::IsNull(Box::new(file_col_expr.clone()))
            };
            let guard = if let Some(cond) = &clause.condition {
                let scope = if clause.matched {
                    &joined_scope
                } else {
                    &src_only_scope
                };
                let bound_cond = self
                    .bind_expr(cond, scope)
                    .map_err(|err| SqlError::at_span(err, cond.span))?;
                self.validate_dml_scalar_expr(&bound_cond, "MERGE WHEN", cond.span)?;
                crate::binder::query::require_boolean(&bound_cond, "MERGE WHEN")
                    .map_err(|err| SqlError::at_span(err, cond.span))?;
                let bool_cond = if bound_cond.get_type() == DataType::Boolean {
                    bound_cond
                } else {
                    cast(bound_cond, DataType::Boolean)
                };
                Expr::Case {
                    operand: None,
                    when_then: vec![(match_guard, bool_cond)],
                    else_expr: Some(Box::new(Expr::Literal(ScalarValue::Boolean(false)))),
                    data_type: DataType::Boolean,
                }
            } else {
                match_guard
            };

            match &clause.action {
                MergeAction::Delete => {
                    bound_clauses.push(BoundMergeClause {
                        guard,
                        action_kind: 1,
                        col_exprs: None,
                    });
                }
                MergeAction::Update(assignments) => {
                    if assignments.is_empty() {
                        exn::bail!(SqlError::invalid_sql(
                            "MERGE UPDATE requires at least one SET assignment"
                        ));
                    }
                    let mut assigned: Vec<Option<Expr>> = vec![None; base_len];
                    for assign in assignments {
                        let parts = ident_parts(&assign.column);
                        let (qual, col_ref) = match parts.as_slice() {
                            [leaf] => (None, *leaf),
                            [prefix @ .., leaf] => (Some(prefix), *leaf),
                            [] => {
                                exn::bail!(SqlError::invalid_sql("Empty MERGE assignment target"))
                            }
                        };
                        let resolved = target_only_scope
                            .resolve(qual, col_ref)
                            .map_err(|err| err.into_sql_error())?;
                        let col_idx = target_cols
                            .iter()
                            .position(|c| c.id == resolved.id)
                            .ok_or_else(|| {
                                SqlError::invalid_sql(format!(
                                    "MERGE target column '{}' not found",
                                    col_ref.value
                                ))
                            })?;
                        if assigned[col_idx].is_some() {
                            exn::bail!(SqlError::invalid_sql(format!(
                                "Duplicate MERGE UPDATE assignment to column '{}'",
                                target.base_schema.field(col_idx).name
                            )));
                        }
                        let bound = self
                            .bind_expr(&assign.value, &joined_scope)
                            .map_err(|err| SqlError::at_span(err, assign.value.span))?;
                        self.validate_dml_scalar_expr(&bound, "MERGE SET", assign.value.span)?;
                        let target_field = target.base_schema.field(col_idx);
                        if !target_field.nullable
                            && matches!(&bound, Expr::Literal(v) if v.is_null())
                        {
                            exn::bail!(
                                SqlError::invalid_sql(format!(
                                    "Cannot assign NULL to NOT NULL column '{}'",
                                    target_field.name
                                ))
                                .with_span(assign.value.span)
                            );
                        }
                        let coerced = if matches!(&bound, Expr::Literal(v) if v.is_null()) {
                            goose_ir::lit(ScalarValue::Null(target_field.data_type.clone()))
                        } else {
                            align_expr_to_field(bound, target_field)
                                .map_err(|err| SqlError::at_span(err, assign.value.span))?
                        };
                        assigned[col_idx] = Some(coerced);
                    }
                    let row_exprs = (0..base_len)
                        .map(|idx| match assigned[idx].take() {
                            Some(e) => e,
                            None => {
                                let src = &target_cols[idx];
                                Expr::Column {
                                    id: src.id,
                                    qualifier: None,
                                    name: src.ir_name.clone(),
                                    data_type: src.data_type.clone(),
                                }
                            }
                        })
                        .collect();
                    bound_clauses.push(BoundMergeClause {
                        guard,
                        action_kind: 2,
                        col_exprs: Some(row_exprs),
                    });
                }
                MergeAction::Insert { columns, values } => {
                    let mut assigned: Vec<Option<Expr>> = vec![None; base_len];
                    if columns.is_empty() {
                        if values.len() != base_len {
                            exn::bail!(SqlError::invalid_sql(format!(
                                "MERGE INSERT has {} values, expected {base_len} target columns",
                                values.len()
                            )));
                        }
                        for (idx, val) in values.iter().enumerate() {
                            let bound = self
                                .bind_expr(val, &src_only_scope)
                                .map_err(|err| SqlError::at_span(err, val.span))?;
                            self.validate_dml_scalar_expr(&bound, "MERGE INSERT", val.span)?;
                            let target_field = target.base_schema.field(idx);
                            if !target_field.nullable
                                && matches!(&bound, Expr::Literal(v) if v.is_null())
                            {
                                exn::bail!(
                                    SqlError::invalid_sql(format!(
                                        "Cannot assign NULL to NOT NULL column '{}'",
                                        target_field.name
                                    ))
                                    .with_span(val.span)
                                );
                            }
                            let coerced = if matches!(&bound, Expr::Literal(v) if v.is_null()) {
                                goose_ir::lit(ScalarValue::Null(target_field.data_type.clone()))
                            } else {
                                align_expr_to_field(bound, target_field)
                                    .map_err(|err| SqlError::at_span(err, val.span))?
                            };
                            assigned[idx] = Some(coerced);
                        }
                    } else {
                        if columns.len() != values.len() {
                            exn::bail!(SqlError::invalid_sql(format!(
                                "MERGE INSERT has {} columns and {} values",
                                columns.len(),
                                values.len()
                            )));
                        }
                        for (col, val) in columns.iter().zip(values.iter()) {
                            let parts = ident_parts(col);
                            let (qual, col_ref) = match parts.as_slice() {
                                [leaf] => (None, *leaf),
                                [prefix @ .., leaf] => (Some(prefix), *leaf),
                                [] => {
                                    exn::bail!(SqlError::invalid_sql("Empty MERGE INSERT column"))
                                }
                            };
                            let resolved = target_only_scope
                                .resolve(qual, col_ref)
                                .map_err(|err| err.into_sql_error())?;
                            let col_idx = target_cols
                                .iter()
                                .position(|c| c.id == resolved.id)
                                .ok_or_else(|| {
                                    SqlError::invalid_sql(format!(
                                        "MERGE target column '{}' not found",
                                        col_ref.value
                                    ))
                                })?;
                            if assigned[col_idx].is_some() {
                                exn::bail!(SqlError::invalid_sql(format!(
                                    "Duplicate MERGE INSERT column '{}'",
                                    target.base_schema.field(col_idx).name
                                )));
                            }
                            let bound = self
                                .bind_expr(val, &src_only_scope)
                                .map_err(|err| SqlError::at_span(err, val.span))?;
                            self.validate_dml_scalar_expr(&bound, "MERGE INSERT", val.span)?;
                            let target_field = target.base_schema.field(col_idx);
                            if !target_field.nullable
                                && matches!(&bound, Expr::Literal(v) if v.is_null())
                            {
                                exn::bail!(
                                    SqlError::invalid_sql(format!(
                                        "Cannot assign NULL to NOT NULL column '{}'",
                                        target_field.name
                                    ))
                                    .with_span(val.span)
                                );
                            }
                            let coerced = if matches!(&bound, Expr::Literal(v) if v.is_null()) {
                                goose_ir::lit(ScalarValue::Null(target_field.data_type.clone()))
                            } else {
                                align_expr_to_field(bound, target_field)
                                    .map_err(|err| SqlError::at_span(err, val.span))?
                            };
                            assigned[col_idx] = Some(coerced);
                        }
                    }
                    let mut row_exprs = Vec::with_capacity(base_len);
                    for (idx, tf) in target.base_schema.fields.iter().enumerate() {
                        match assigned[idx].take() {
                            Some(e) => row_exprs.push(e),
                            None => {
                                if !tf.nullable {
                                    exn::bail!(SqlError::invalid_sql(format!(
                                        "MERGE INSERT missing value for NOT NULL column '{}'",
                                        tf.name
                                    )));
                                }
                                row_exprs
                                    .push(goose_ir::lit(ScalarValue::Null(tf.data_type.clone())));
                            }
                        }
                    }
                    bound_clauses.push(BoundMergeClause {
                        guard,
                        action_kind: 3,
                        col_exprs: Some(row_exprs),
                    });
                }
            }
        }

        // Stage 1: evaluate WHEN guards once per joined row into `__goose_merge_clause`.
        let mut s1_exprs = Vec::with_capacity(joined_schema.len() + 1);
        let mut s1_fields = Vec::with_capacity(joined_schema.len() + 1);
        for f in &joined_schema.fields {
            let cid =
                f.id.bound()
                    .ok_or_else(|| SqlError::invalid_sql("Missing joined column ID in MERGE"))?;
            s1_exprs.push(Expr::Column {
                id: cid,
                qualifier: None,
                name: f.name.clone(),
                data_type: f.data_type.clone(),
            });
            s1_fields.push(f.clone());
        }
        let clause_col_id = goose_ir::next_column_id();
        let clause_col_name = "__goose_merge_clause".to_owned();
        let clause_case = Expr::Case {
            operand: None,
            when_then: bound_clauses
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    (
                        c.guard.clone(),
                        goose_ir::lit(ScalarValue::Int32((i + 1) as i32)),
                    )
                })
                .collect(),
            else_expr: Some(Box::new(goose_ir::lit(ScalarValue::Int32(0)))),
            data_type: DataType::Int32,
        };
        s1_exprs.push(clause_case);
        s1_fields.push(Field::new(&clause_col_name, DataType::Int32, false).with_id(clause_col_id));
        let with_clause = LogicalPlan::Project {
            input: Box::new(joined_plan),
            exprs: s1_exprs,
            schema: Schema::new(s1_fields),
        };

        // Stage 2: drop unmatched/no-op rows (`__goose_merge_clause != 0`).
        let clause_ref = Expr::Column {
            id: clause_col_id,
            qualifier: None,
            name: clause_col_name,
            data_type: DataType::Int32,
        };
        let filtered = LogicalPlan::Filter {
            input: Box::new(with_clause),
            predicate: Expr::BinaryExpr {
                left: Box::new(clause_ref.clone()),
                op: BinaryOp::NotEq,
                right: Box::new(goose_ir::lit(ScalarValue::Int32(0))),
                data_type: DataType::Boolean,
            },
        };

        // Stage 3: project `(file_col, pos_col, action_col, row_id_col, target_cols...)`.
        let action_col = "__goose_dml_action".to_owned();
        let action_field =
            Field::new(&action_col, DataType::Int32, false).with_id(goose_ir::next_column_id());
        let action_case = Expr::Case {
            operand: Some(Box::new(clause_ref.clone())),
            when_then: bound_clauses
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    (
                        goose_ir::lit(ScalarValue::Int32((i + 1) as i32)),
                        goose_ir::lit(ScalarValue::Int32(c.action_kind)),
                    )
                })
                .collect(),
            else_expr: Some(Box::new(goose_ir::lit(ScalarValue::Int32(0)))),
            data_type: DataType::Int32,
        };

        let mut proj_exprs = Vec::with_capacity(4 + base_len);
        let mut proj_fields = Vec::with_capacity(4 + base_len);
        proj_exprs.push(file_col_expr);
        proj_exprs.push(pos_col_expr);
        proj_exprs.push(action_case);
        proj_exprs.push(row_id_col_expr);
        proj_fields.push(file_field);
        proj_fields.push(pos_field);
        proj_fields.push(action_field);
        proj_fields.push(row_id_field);

        for (col_idx, tf) in target.base_schema.fields.iter().enumerate() {
            let mut branches = Vec::new();
            for (i, c) in bound_clauses.iter().enumerate() {
                if let Some(ref exprs) = c.col_exprs {
                    branches.push((
                        goose_ir::lit(ScalarValue::Int32((i + 1) as i32)),
                        exprs[col_idx].clone(),
                    ));
                }
            }
            let expr = if branches.is_empty() {
                goose_ir::lit(ScalarValue::Null(tf.data_type.clone()))
            } else {
                Expr::Case {
                    operand: Some(Box::new(clause_ref.clone())),
                    when_then: branches,
                    else_expr: Some(Box::new(goose_ir::lit(ScalarValue::Null(
                        tf.data_type.clone(),
                    )))),
                    data_type: tf.data_type.clone(),
                }
            };
            let mut out_field = tf.clone().with_id(goose_ir::next_column_id());
            out_field.nullable = true;
            proj_exprs.push(expr);
            proj_fields.push(out_field);
        }

        let plan = LogicalPlan::Project {
            input: Box::new(filtered),
            exprs: proj_exprs,
            schema: Schema::new(proj_fields),
        };
        Ok(SqlStatement::Merge {
            table: target.table_name,
            file_col: target.file_col,
            pos_col: target.pos_col,
            row_id_col,
            action_col,
            plan,
            explain: None,
        })
    }

    pub(crate) fn bind_insert(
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
            for option in &options {
                let key = option.key_text().to_ascii_lowercase();
                let is_commit_prop = (key.starts_with("commit.") || key.starts_with("summary."))
                    && matches!(option.value, OptionValue::Scalar(OptionAtom::String(..)));
                if key != "expected_version" && key != "expected_snapshot_id" && !is_commit_prop {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Invalid INSERT option '{key}'"
                    )));
                }
            }
            let mut parsed =
                EtlOptionBuilder::new(target.format.clone(), true, SinkWriteMode::Append);
            parsed.apply(options, "INSERT")?;
            parsed.finish_format_options_for_table(Some(&table_name), "INSERT")?;
            match parsed.options.expected_version {
                goose_ir::CommitPrecondition::Unchecked => {}
                goose_ir::CommitPrecondition::RequireEmpty
                | goose_ir::CommitPrecondition::RequireVersion(0) => {
                    target.options.expected_version = goose_ir::CommitPrecondition::RequireEmpty;
                }
                precondition @ goose_ir::CommitPrecondition::RequireVersion(_) => {
                    target.options.expected_version = precondition;
                }
            }
            if let Some(key) = parsed.options.idempotency_key {
                target.options.idempotency_key = Some(key);
            }
            target
                .options
                .commit_properties
                .extend(parsed.options.commit_properties);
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

    pub(crate) fn resolve_insert_target(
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
            crate::IcebergMetadataTable::attach_lookup_hint(
                self.provider.missing_table_message(name),
                name,
            )
        ));
    }

    pub(crate) fn plan_insert_into(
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
                align_expr_to_field(goose_ir::col_ref(sf), tf)?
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
            lateral: false,
            name,
            alias,
            args,
            with_ordinality: false,
            sample: None,
            version: None,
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
