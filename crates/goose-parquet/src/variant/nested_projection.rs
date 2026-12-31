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

use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::IoError;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use parquet::arrow::ProjectionMask;
use parquet::basic::ConvertedType;
use parquet::basic::Repetition;
use parquet::basic::Type as Physical;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::schema::types::SchemaDescriptor;
use parquet::schema::types::Type;
use parquet::schema::types::TypePtr;

use crate::decoder::EarlyPredicate;

pub struct StructFilter {
    pub root: usize,
    fields: Vec<String>,
    text: bool,
    cast: Option<(DataType, bool)>,
    op: BinaryOp,
    literal: ScalarValue,
}

impl StructFilter {
    pub(crate) fn apply(
        &self,
        batch: &RowVector,
        position: usize,
        mut active: SelectivityVector,
    ) -> exn::Result<SelectivityVector, IoError> {
        if active.active_count() == 0 {
            return Ok(active);
        }
        let value = goose_function::variant::eval_variant_field_path(
            &batch.columns[position],
            &self.fields,
            self.text,
            Some(&active),
        )
        .and_then(|value| match &self.cast {
            Some((target, true)) => goose_function::eval_try_cast(&value, Some(&active), target),
            Some((target, false)) => goose_function::eval_cast(&value, Some(&active), target),
            None => Ok(value),
        })
        .map_err(|error| {
            let cause = IoError::new(error.code, error.message.clone());
            error.raise(cause)
        })?;
        active = goose_function::eval_cmp_selection_with_active(
            &value,
            self.op,
            &Vector::new_constant(self.literal.clone(), batch.num_rows),
            Some(&active),
        )
        .map_err(crate::from_vector)?;
        Ok(active)
    }
}

#[derive(Default)]
pub struct StructFilters {
    pub pushdown: Vec<StructFilter>,
    extra_paths: Vec<(usize, Vec<String>)>,
    opaque_roots: HashSet<usize>,
}

fn record_filter_uses(
    expr: &Expr,
    schema: &Schema,
    extra_paths: &mut Vec<(usize, Vec<String>)>,
    opaque_roots: &mut HashSet<usize>,
) {
    if let Some((column @ Expr::Column { .. }, path, _)) = expr.exact_variant_path()
        && let Some(root) = goose_ir::properties::physical_column_slot(column, schema)
    {
        if !path.is_empty() {
            extra_paths.push((root, path));
        } else {
            opaque_roots.insert(root);
        }
        return;
    }
    match expr {
        Expr::IsNull(inner) | Expr::IsNotNull(inner)
            if matches!(inner.as_ref(), Expr::Column { .. }) => {}
        Expr::Column { .. } => {
            if let Some(root) = goose_ir::properties::physical_column_slot(expr, schema) {
                opaque_roots.insert(root);
            }
        }
        Expr::ScalarSubquery(_)
        | Expr::Exists { .. }
        | Expr::InSubquery { .. }
        | Expr::OuterColumn { .. } => {
            let mut referenced = HashSet::new();
            expr.referenced_columns(&mut referenced);
            opaque_roots.extend(
                referenced
                    .drain()
                    .filter_map(|column| schema.index_of(&column)),
            );
        }
        _ => {
            let _ = expr.any_child(|child| {
                record_filter_uses(child, schema, extra_paths, opaque_roots);
                false
            });
        }
    }
}

pub fn static_filters(meta: &ParquetMetaData, schema: &Schema, filters: &[Expr]) -> StructFilters {
    let roots = meta
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let mut result = StructFilters::default();
    for expr in filters
        .iter()
        .cloned()
        .flat_map(goose_ir::split_conjunction)
    {
        if let Some(filter) = parse_filter(&expr, schema, roots) {
            result.pushdown.push(filter);
        } else {
            record_filter_uses(
                &expr,
                schema,
                &mut result.extra_paths,
                &mut result.opaque_roots,
            );
        }
    }
    result
}

fn parse_filter(expr: &Expr, schema: &Schema, roots: &[TypePtr]) -> Option<StructFilter> {
    let Expr::BinaryExpr {
        left, op, right, ..
    } = expr
    else {
        return None;
    };
    let (path, op, literal) = match (left.as_ref(), right.as_ref()) {
        (left, Expr::Literal(literal)) => (left, *op, literal),
        (Expr::Literal(literal), right) => (right, op.flip_comparison()?, literal),
        _ => return None,
    };
    if !op.is_comparison() {
        return None;
    }
    let (path, cast) = match path {
        Expr::Cast { expr, data_type } | Expr::TryCast { expr, data_type }
            if matches!(
                data_type,
                DataType::Int32 | DataType::Int64 | DataType::Float64 | DataType::Boolean
            ) && literal.data_type() == *data_type
                && !literal.is_null() =>
        {
            (
                expr.as_ref(),
                Some((data_type.clone(), matches!(path, Expr::TryCast { .. }))),
            )
        }
        _ if matches!(literal, ScalarValue::Utf8(_)) => (path, None),
        _ => return None,
    };
    let (column, fields, text) = path.exact_variant_path()?;
    if cast.is_none() && !text {
        return None;
    }
    let root = goose_ir::properties::physical_column_slot(column, schema)?;
    if fields.is_empty() || !roots.get(root).is_some_and(|root| root.is_group()) {
        return None;
    }
    // An ordinary cast must be total even on rows an earlier residual might
    // exclude. TRY_CAST uses the regular conversion kernel for mismatches.
    if let Some((target, false)) = &cast
        && (text || !total_leaf_cast(&roots[root], &fields, target))
    {
        return None;
    }
    Some(StructFilter {
        root,
        fields,
        text,
        cast,
        op,
        literal: literal.clone(),
    })
}

fn total_leaf_cast(mut node: &Type, path: &[String], target: &DataType) -> bool {
    for key in path {
        if !is_plain_struct(node) {
            return false;
        }
        let mut fields = node.get_fields().iter().filter(|f| f.name() == key);
        let Some(field) = fields.next() else {
            return false;
        };
        if fields.next().is_some() {
            return false;
        }
        node = field;
    }
    let info = node.get_basic_info();
    node.is_primitive()
        && info.repetition() != Repetition::REPEATED
        && info.logical_type_ref().is_none()
        && info.converted_type() == ConvertedType::NONE
        && matches!(
            (node.get_physical_type(), target),
            (Physical::INT32, DataType::Int32 | DataType::Int64)
                | (Physical::INT64, DataType::Int64)
                | (Physical::FLOAT | Physical::DOUBLE, DataType::Float64)
                | (Physical::BOOLEAN, DataType::Boolean)
        )
}

pub fn project_leaves(
    parquet: &SchemaDescriptor,
    rg: &RowGroupMetaData,
    decoded: &[usize],
    projected: &[usize],
    predicates: &[(usize, Vec<EarlyPredicate>)],
    field_filters: &StructFilters,
    struct_leaf_paths: Option<&std::collections::HashMap<usize, Vec<Vec<String>>>>,
) -> ProjectionMask {
    let roots = parquet.root_schema().get_fields();
    let mut leaves = Vec::new();
    for &root in decoded {
        let root_leaves = (0..parquet.num_columns())
            .filter(|&leaf| parquet.get_column_root_idx(leaf) == root)
            .collect::<Vec<_>>();
        let explicit = struct_leaf_paths.and_then(|paths| paths.get(&root));
        let needs_root = (projected.contains(&root) && explicit.is_none())
            || field_filters.opaque_roots.contains(&root)
            || predicates.iter().any(|(col, predicates)| {
                *col == root
                    && predicates
                        .iter()
                        .any(|p| !matches!(p, EarlyPredicate::IsNull | EarlyPredicate::IsNotNull))
            });
        if needs_root || roots.get(root).is_none_or(|root| !is_plain_struct(root)) {
            leaves.extend(root_leaves);
            continue;
        }

        let mut nested_containers = Vec::new();
        collect_nonstruct_paths(&roots[root], &mut Vec::new(), &mut nested_containers);
        let mut keep = HashSet::new();
        let inferred_paths = field_filters
            .pushdown
            .iter()
            .filter(|filter| filter.root == root)
            .map(|filter| &filter.fields)
            .chain(
                field_filters
                    .extra_paths
                    .iter()
                    .filter(|(col, _)| *col == root)
                    .map(|(_, path)| path),
            );
        for path in explicit.into_iter().flatten().chain(inferred_paths) {
            for &leaf in &root_leaves {
                let column = parquet.column(leaf);
                let parts = column.path().parts();
                let leaf_path = &parts[1..];
                if leaf_path.starts_with(path)
                    || path.starts_with(leaf_path)
                    || nested_containers.iter().any(|container| {
                        path.starts_with(&container[1..]) && parts.starts_with(container)
                    })
                {
                    keep.insert(leaf);
                }
            }
        }
        // A structural null test still needs a level stream if no child is requested.
        if keep.is_empty()
            && let Some(&leaf) = root_leaves
                .iter()
                .min_by_key(|&&leaf| rg.column(leaf).compressed_size())
        {
            keep.insert(leaf);
        }
        leaves.extend(keep);
    }
    ProjectionMask::leaves(parquet, leaves)
}

fn is_plain_struct(field: &Type) -> bool {
    let info = field.get_basic_info();
    field.is_group()
        && info.repetition() != Repetition::REPEATED
        && info.logical_type_ref().is_none()
        && info.converted_type() == ConvertedType::NONE
}

// Collections and logical variants have physical wrapper fields that do not appear
// in SQL paths. Keep the complete subtree once a path enters one.
fn collect_nonstruct_paths(field: &Type, path: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
    if !field.is_group() {
        return;
    }
    path.push(field.name().to_owned());
    if is_plain_struct(field) {
        for child in field.get_fields() {
            collect_nonstruct_paths(child, path, out);
        }
    } else {
        out.push(path.clone());
    }
    path.pop();
}
