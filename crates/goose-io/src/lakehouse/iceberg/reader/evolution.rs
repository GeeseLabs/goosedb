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
use std::sync::Arc;

use goose_function::stats::ColumnStats;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::RowGroupMetaData;
use parquet::schema::types::ColumnDescriptor;

use crate::IoError;
use crate::iceberg::manifest::DataFileEntry;
use crate::iceberg::manifest::LAST_UPDATED_SEQUENCE;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergFieldExt;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::child_mapping_key;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::check_parquet_column;
use crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use crate::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use crate::parquet_reader::extract_rg_col_stats_with_order;
use crate::parquet_reader::map_parquet_type;

#[derive(Debug, Clone)]
pub enum FileColumnSource {
    /// Column read directly from Parquet leaf column `file_col_idx` with matching type.
    Direct {
        file_col_idx: usize,
    },
    Nested {
        root: usize,
        leaves: Vec<usize>,
    },
    /// Column read from Parquet leaf column `file_col_idx` and promoted (`Int32->Int64` or
    /// `Float32->Float64`).
    Promoted {
        file_col_idx: usize,
        file_type: DataType,
    },
    /// Column absent from this Parquet file (synthesized from identity partition, v3
    /// `initial-default`, or NULL).
    Constant(ScalarValue),
    Lineage {
        file_col_idx: Option<usize>,
        fallback: Option<i64>,
        add_position: bool,
    },
}

fn parquet_type_has_id(ty: &parquet::schema::types::Type) -> bool {
    if ty.get_basic_info().has_id() {
        return true;
    }
    ty.is_group()
        && ty
            .get_fields()
            .iter()
            .any(|child| parquet_type_has_id(child))
}

fn parquet_root_matches(
    root: &parquet::schema::types::Type,
    root_idx: usize,
    any_has_id: bool,
    ice_field: &IcebergField,
    name_mapping: Option<&HashMap<String, i32>>,
) -> bool {
    let info = root.get_basic_info();
    if any_has_id {
        info.has_id() && info.id() == ice_field.id
    } else if let Some(map) = name_mapping {
        map.get(root.name()) == Some(&ice_field.id)
    } else {
        i32::try_from(root_idx + 1).ok() == Some(ice_field.id)
    }
}

pub(crate) fn find_parquet_col(
    cols: &[Arc<ColumnDescriptor>],
    field_id: i32,
    name: &str,
) -> Option<usize> {
    let any_has_id = cols.iter().any(|c| c.self_type().get_basic_info().has_id());
    cols.iter().position(|c| {
        if c.path().parts().len() != 1 {
            return false;
        }
        let info = c.self_type().get_basic_info();
        if any_has_id {
            info.has_id() && info.id() == field_id
        } else {
            c.name() == name
        }
    })
}

pub(crate) fn match_parquet_column(
    meta: &ParquetMetaData,
    ice_field: &IcebergField,
    name_mapping: Option<&HashMap<String, i32>>,
) -> Option<usize> {
    let desc = meta.file_metadata().schema_descr();
    let roots = desc.root_schema().get_fields();
    let any_has_id = roots.iter().any(|root| parquet_type_has_id(root));
    desc.columns().iter().enumerate().find_map(|(index, col)| {
        if col.max_rep_level() != 0 {
            return None;
        }
        let info = col.self_type().get_basic_info();
        let id = if any_has_id {
            info.has_id().then(|| info.id())?
        } else if let Some(names) = name_mapping {
            let (root, children) = col.path().parts().split_first()?;
            children
                .iter()
                .try_fold(*names.get(root)?, |parent, child| {
                    names.get(&child_mapping_key(parent, child)).copied()
                })?
        } else {
            let root = desc.get_column_root_idx(index);
            if roots[root].is_group() {
                return None;
            }
            i32::try_from(root + 1).ok()?
        };
        (id == ice_field.id).then_some(index)
    })
}

pub(crate) fn validate_iceberg_type_compat(
    file_dt: &DataType,
    target_dt: &DataType,
    col_name: &str,
) -> exn::Result<(), IoError> {
    if file_dt == target_dt {
        return Ok(());
    }
    match (file_dt, target_dt) {
        (DataType::Decimal(p, s), DataType::Decimal(q, t)) if s == t && p <= q => Ok(()),
        (DataType::Int32, DataType::Int64)
        | (DataType::Float32, DataType::Float64)
        | (DataType::Utf8, DataType::Variant) => Ok(()),
        _ => Err(exn::Exn::new(IoError::data_corruption(format!(
            "Incompatible Parquet type {file_dt:?} for Iceberg column '{col_name}' (expected {target_dt:?})"
        )))),
    }
}

fn row_locator_source(ice_field: &IcebergField, df: &DataFileEntry) -> Option<FileColumnSource> {
    match ice_field.id {
        POS_DELETE_FILE_PATH_FIELD_ID => Some(FileColumnSource::Constant(ScalarValue::Utf8(
            df.file_path.clone(),
        ))),
        POS_DELETE_POS_FIELD_ID => Some(FileColumnSource::Lineage {
            file_col_idx: None,
            fallback: Some(0),
            add_position: true,
        }),
        _ => None,
    }
}

/// Native `ParquetMorsel` projection plan built strictly from Iceberg `field_id`
/// mappings, independent of physical column ordinals, dropped columns, renames, or
/// unprojected evolved columns.
pub(crate) struct DirectParquetPlan {
    pub(crate) file_schema: Arc<Schema>,
    pub(crate) projection: Arc<[usize]>,
    pub(crate) is_identity: bool,
}

/// Builds a native `ParquetMorsel` direct projection plan when every output column and
/// every column referenced by `filters` / `runtime_filters` resolves via Iceberg `field_id`
/// to `FileColumnSource::Direct { file_col_idx }` in a flat Parquet file.
pub(crate) fn build_direct_parquet_plan(
    meta: &ParquetMetaData,
    table_schema: &Schema,
    column_sources: &[FileColumnSource],
    proj_indices: &[usize],
    filters: &[Expr],
    runtime_filters: &[RuntimeFilter],
) -> Option<DirectParquetPlan> {
    if crate::parquet_variant::has_nested_parquet_fields(meta) {
        return None;
    }
    let pq_cols = meta.file_metadata().schema_descr().columns();
    // Preserve the planner identity at the physical leaf selected by the
    // Iceberg field mapping. A planner ID and a field ID are separate domains.
    let mut needed = HashMap::<usize, ColumnId>::new();
    for &slot in proj_indices {
        needed.insert(slot, table_schema.fields.get(slot)?.id);
    }
    for expr in filters {
        let unresolved = expr.any_expr(&mut |node| {
            if let Expr::Column { id, .. } = node {
                let Some(slot) = goose_ir::properties::physical_column_slot(node, table_schema)
                else {
                    return true;
                };
                let binding = needed.entry(slot).or_insert(*id);
                if id.is_bound() {
                    if binding.is_bound() && binding != id {
                        return true;
                    }
                    *binding = *id;
                }
            }
            false
        });
        if unresolved {
            return None;
        }
    }
    for rf in runtime_filters {
        let idx = table_schema.index_of(&rf.column_name).or_else(|| {
            table_schema
                .fields
                .iter()
                .position(|f| f.name.eq_ignore_ascii_case(&rf.column_name))
        })?;
        needed.entry(idx).or_insert(table_schema.field(idx).id);
    }
    let direct_col = |ti: usize| match column_sources.get(ti)? {
        FileColumnSource::Direct { file_col_idx } if *file_col_idx < pq_cols.len() => {
            Some(*file_col_idx)
        }
        _ => None,
    };
    let mapped_proj: Vec<usize> = proj_indices
        .iter()
        .map(|&ti| direct_col(ti))
        .collect::<Option<_>>()?;
    let is_identity = pq_cols.len() >= table_schema.len()
        && (0..table_schema.len()).all(|ti| direct_col(ti) == Some(ti));

    let mut fields: Vec<Field> = (0..pq_cols.len())
        .map(|j| Field::new(format!("\0__goose_unmapped_{j}"), DataType::Null, true))
        .collect();
    for (ti, id) in needed {
        let file_col_idx = direct_col(ti)?;
        fields[file_col_idx] = table_schema.field(ti).clone().with_id(id);
    }
    Some(DirectParquetPlan {
        file_schema: Arc::new(Schema::new(fields)),
        projection: Arc::from(mapped_proj),
        is_identity,
    })
}

pub(crate) fn build_file_column_mapping(
    meta: &ParquetMetaData,
    table_schema: &Schema,
    ice_fields: &[IcebergField],
    name_mapping: Option<&HashMap<String, i32>>,
    df: &DataFileEntry,
    part_spec: Option<&PartitionSpec>,
    lineage: (Option<i64>, i64),
) -> exn::Result<(Vec<FileColumnSource>, bool), IoError> {
    let pq_cols = meta.file_metadata().schema_descr().columns();
    let roots = meta
        .file_metadata()
        .schema_descr()
        .root_schema()
        .get_fields();
    let ranges = crate::parquet_variant::root_leaf_ranges(meta);
    let any_has_id = roots.iter().any(|root| parquet_type_has_id(root));

    let mut mapping = Vec::with_capacity(table_schema.len());
    // Iceberg v3 rewrites (OPTIMIZE / CoW DML) append physical `_row_id` and
    // `_last_updated_sequence_number` columns after the table columns. Keep the
    // native `ParquetMorsel` fast path when every table column `0..table_schema.len()`
    // maps 1:1 and any extra trailing physical columns are strictly reserved v3
    // lineage columns (unprojected by normal table queries; queries that project
    // `_row_id` / `_last_updated_sequence_number` explicitly set `is_identity = false`
    // in the loop below).
    let mut is_identity = roots.len() == pq_cols.len()
        && pq_cols.len() >= table_schema.len()
        && pq_cols[table_schema.len()..].iter().all(|col| {
            let info = col.self_type().get_basic_info();
            col.path().parts().len() == 1
                && info.has_id()
                && matches!(info.id(), ROW_ID | LAST_UPDATED_SEQUENCE)
        });

    for (table_idx, (field, ice_field)) in table_schema
        .fields
        .iter()
        .zip(ice_fields.iter())
        .enumerate()
    {
        if let Some(locator) = row_locator_source(ice_field, df) {
            mapping.push(locator);
            is_identity = false;
            continue;
        }
        if matches!(ice_field.id, ROW_ID | LAST_UPDATED_SEQUENCE) {
            let file_col_idx = pq_cols.iter().position(|col| {
                let info = col.self_type().get_basic_info();
                col.path().parts().len() == 1 && info.has_id() && info.id() == ice_field.id
            });
            if let Some(ci) = file_col_idx
                && map_parquet_type(&pq_cols[ci])? != DataType::Int64
            {
                return Err(exn::Exn::new(IoError::invalid_sql(format!(
                    "Invalid Iceberg lineage type for {}",
                    field.name
                ))));
            }
            mapping.push(lineage_source(ice_field, lineage, file_col_idx));
            is_identity = false;
            continue;
        }
        if let Some((index, _)) = roots.iter().enumerate().find(|(root_idx, root)| {
            root.is_group()
                && parquet_root_matches(root, *root_idx, any_has_id, ice_field, name_mapping)
        }) {
            validate_iceberg_type_compat(&DataType::Variant, &field.data_type, &field.name)?;
            mapping.push(FileColumnSource::Nested {
                root: index,
                leaves: ranges[index].clone().collect(),
            });
            is_identity = false;
            continue;
        }
        if let Some(file_col_idx) = roots.iter().enumerate().find_map(|(root_idx, root)| {
            if root.is_group() {
                return None;
            }
            parquet_root_matches(root, root_idx, any_has_id, ice_field, name_mapping)
                .then(|| ranges[root_idx].start)
        }) {
            let file_dt =
                check_parquet_column(&pq_cols[file_col_idx], ice_field, &field.data_type)?;
            if file_dt == field.data_type {
                if file_col_idx != table_idx {
                    is_identity = false;
                }
                mapping.push(FileColumnSource::Direct { file_col_idx });
            } else {
                is_identity = false;
                mapping.push(FileColumnSource::Promoted {
                    file_col_idx,
                    file_type: file_dt,
                });
            }
        } else {
            is_identity = false;
            mapping.push(absent_column_source(field, ice_field, df, part_spec)?);
        }
    }

    Ok((mapping, is_identity))
}

/// Shared table-schema, partition, and lineage context for mapping data-file columns.
pub(crate) struct ColumnMappingContext<'a> {
    pub(crate) table_schema: &'a Schema,
    pub(crate) ice_fields: &'a [IcebergField],
    pub(crate) name_mapping: Option<&'a HashMap<String, i32>>,
    pub(crate) df: &'a DataFileEntry,
    pub(crate) part_spec: Option<&'a PartitionSpec>,
    pub(crate) lineage: (Option<i64>, i64),
}

/// Maps the columns of a `.goose` data file onto the table schema, like
/// [`build_file_column_mapping`] for Parquet. Columns resolve by Iceberg field ID when the
/// writer assigned the table's IDs (`file_ids`), and otherwise through the table's name
/// mapping or by name. The mapping is the identity when every table column is stored at its
/// own position with its own type. A renamed column keeps the identity: a scan reads it under
/// the table's name.
pub(crate) fn build_goose_column_mapping(
    file_schema: &Schema,
    file_ids: Option<&[u32]>,
    ctx: &ColumnMappingContext<'_>,
) -> exn::Result<(Vec<FileColumnSource>, bool), IoError> {
    let ColumnMappingContext {
        table_schema,
        ice_fields,
        name_mapping,
        df,
        part_spec,
        lineage,
    } = *ctx;
    let by_id = |id: i32| {
        let id = u32::try_from(id).ok()?;
        file_ids?.iter().position(|&file_id| file_id == id)
    };
    let mut mapping = Vec::with_capacity(table_schema.len());
    let mut is_identity = file_schema.len() == table_schema.len();
    for (table_idx, (field, ice_field)) in table_schema
        .fields
        .iter()
        .zip(ice_fields.iter())
        .enumerate()
    {
        if let Some(locator) = row_locator_source(ice_field, df) {
            mapping.push(locator);
            is_identity = false;
            continue;
        }
        if matches!(ice_field.id, ROW_ID | LAST_UPDATED_SEQUENCE) {
            let file_col_idx = by_id(ice_field.id);
            if file_col_idx.is_some_and(|ci| file_schema.field(ci).data_type != DataType::Int64) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Invalid Iceberg lineage type for {}",
                    field.name
                )));
            }
            mapping.push(lineage_source(ice_field, lineage, file_col_idx));
            is_identity = false;
            continue;
        }
        let file_col_idx = if file_ids.is_some() {
            by_id(ice_field.id)
        } else if let Some(map) = name_mapping {
            file_schema
                .fields
                .iter()
                .position(|f| map.get(&f.name) == Some(&ice_field.id))
        } else {
            usize::try_from(ice_field.id)
                .ok()
                .and_then(|id| id.checked_sub(1))
                .filter(|&idx| idx < file_schema.len())
        };
        let Some(file_col_idx) = file_col_idx else {
            is_identity = false;
            mapping.push(absent_column_source(field, ice_field, df, part_spec)?);
            continue;
        };
        let file_field = file_schema.field(file_col_idx);
        validate_iceberg_type_compat(&file_field.data_type, &field.data_type, &field.name)?;
        if file_field.data_type == field.data_type {
            is_identity &= file_col_idx == table_idx;
            mapping.push(FileColumnSource::Direct { file_col_idx });
        } else {
            is_identity = false;
            mapping.push(FileColumnSource::Promoted {
                file_col_idx,
                file_type: file_field.data_type.clone(),
            });
        }
    }
    Ok((mapping, is_identity))
}

/// Row lineage column `ice_field` (`_row_id` or `_last_updated_sequence_number`) read from
/// `file_col_idx` when the file stores it, and otherwise inherited from the manifest entry.
pub(crate) fn lineage_source(
    ice_field: &IcebergField,
    lineage: (Option<i64>, i64),
    file_col_idx: Option<usize>,
) -> FileColumnSource {
    let add_position = ice_field.id == ROW_ID;
    let fallback = if add_position {
        lineage.0
    } else {
        Some(lineage.1)
    };
    FileColumnSource::Lineage {
        file_col_idx,
        fallback,
        add_position,
    }
}

/// Resolves an identity-partition constant value for `ice_field` from `df.partition` when
/// `part_spec` maps `ice_field.id` via an `identity` transform.
pub(crate) fn identity_partition_value(
    field: &goose_ir::Field,
    ice_field: &IcebergField,
    df: &DataFileEntry,
    part_spec: Option<&PartitionSpec>,
) -> Option<exn::Result<ScalarValue, IoError>> {
    part_spec
        .and_then(|ps| {
            ps.fields
                .iter()
                .find(|pf| {
                    pf.single_source_id() == Some(ice_field.id)
                        && pf.transform.eq_ignore_ascii_case("identity")
                })
                .and_then(|pf| df.partition.get(&pf.name))
        })
        .map(|val_opt| match val_opt {
            Some(sv) => sv.cast_to(&field.data_type).map_err(|e| {
                exn::Exn::new(IoError::cas_conflict(format!(
                    "Failed to cast Iceberg partition value for column '{}' in '{}': {e}",
                    ice_field.name, df.file_path
                )))
            }),
            None => Ok(ScalarValue::Null(field.data_type.clone())),
        })
}

/// A column the data file does not store: its identity partition value, its v3
/// `initial-default`, or NULL when the column is optional.
pub fn absent_column_source(
    field: &goose_ir::Field,
    ice_field: &IcebergField,
    df: &DataFileEntry,
    part_spec: Option<&PartitionSpec>,
) -> exn::Result<FileColumnSource, IoError> {
    let part_const = identity_partition_value(field, ice_field, df, part_spec).transpose()?;
    if let Some(sv) = part_const {
        Ok(FileColumnSource::Constant(sv))
    } else if !ice_field.initial_default.is_null() {
        let default_json = &ice_field.initial_default;
        let sv = ice_field.scalar_default(default_json)?;
        Ok(FileColumnSource::Constant(sv))
    } else if !ice_field.required {
        Ok(FileColumnSource::Constant(ScalarValue::Null(
            field.data_type.clone(),
        )))
    } else {
        Err(exn::Exn::new(IoError::internal(format!(
            "Iceberg data file '{}' is missing required column '{}' (field_id={}) with no initial-default",
            df.file_path, ice_field.name, ice_field.id
        ))))
    }
}

pub(crate) fn promote_vector(vec: &Vector, target_dt: &DataType) -> exn::Result<Vector, IoError> {
    let flat = vec.to_flat();
    match (flat, target_dt) {
        (FlatVector::Int32 { values, nulls }, DataType::Int64) => {
            let widened: Vec<i64> = values.as_slice().iter().map(|&v| i64::from(v)).collect();
            Ok(Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&widened),
                nulls,
            }))
        }
        (FlatVector::Float32 { values, nulls }, DataType::Float64) => {
            let widened: Vec<f64> = values.as_slice().iter().map(|&v| f64::from(v)).collect();
            Ok(Vector::Flat(FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&widened),
                nulls,
            }))
        }
        (
            FlatVector::Decimal128 {
                values,
                nulls,
                scale,
                ..
            },
            DataType::Decimal(p, s),
        ) if scale == *s => Ok(Vector::Flat(FlatVector::Decimal128 {
            values,
            nulls,
            scale,
            precision: *p,
        })),
        // Only 16-byte values of a UUID column without the UUID annotation convert to text.
        (stored @ FlatVector::Binary { .. }, DataType::Utf8) => {
            let texts = (0..stored.len())
                .map(|row| {
                    let value = stored.get_scalar(row);
                    if value.is_null() {
                        return Ok(ScalarValue::Null(DataType::Utf8));
                    }
                    widen_scalar_stat(value, target_dt).ok_or_else(|| {
                        IoError::data_corruption("Invalid Iceberg UUID length").into()
                    })
                })
                .collect::<exn::Result<Vec<_>, IoError>>()?;
            Vector::from_scalars(target_dt, &texts).map_err(IoError::from_vector)
        }
        (
            FlatVector::Utf8 {
                views,
                buffers,
                nulls,
                ..
            },
            DataType::Variant,
        ) => {
            let mut out = goose_vector::VariantVectorBuilder::with_capacity(views.len());
            let mut vb = goose_ir::VariantBuilder::new();
            for (i, view) in views.as_slice().iter().enumerate() {
                if nulls.as_ref().is_some_and(|n| !n.is_set(i)) {
                    out.append_null();
                } else {
                    vb.clear();
                    goose_ir::variant::parse_json_into(view.as_str(&buffers), &mut vb).map_err(
                        |e| IoError::data_corruption(format!("Invalid Iceberg variant JSON: {e}")),
                    )?;
                    out.try_append_builder(&mut vb)
                        .map_err(IoError::from_vector)?;
                }
            }
            Ok(Vector::Flat(out.finish()))
        }
        (_, dt) => Err(exn::Exn::new(IoError::invalid_sql(format!(
            "Unsupported Iceberg type promotion to {dt:?}"
        )))),
    }
}

pub(crate) fn widen_scalar_stat(sv: ScalarValue, target_dt: &DataType) -> Option<ScalarValue> {
    if sv.data_type() == *target_dt {
        return Some(sv);
    }
    match (sv, target_dt) {
        (v @ ScalarValue::Decimal128(..), dt @ DataType::Decimal(..)) => v.cast_to(dt).ok(),
        (ScalarValue::Int32(v), DataType::Int64) => Some(ScalarValue::Int64(i64::from(v))),
        (ScalarValue::Float32(v), DataType::Float64) => Some(ScalarValue::Float64(f64::from(v))),
        (ScalarValue::Binary(id), DataType::Utf8) => StoredType::Uuid.decode(&id),
        _ => None,
    }
}

pub(crate) fn adapted_rg_stats(
    column_sources: &[FileColumnSource],
    schema: &Schema,
    rg_meta: &RowGroupMetaData,
    file_meta: &parquet::file::metadata::FileMetaData,
    rg_rows: usize,
) -> Vec<Option<ColumnStats>> {
    column_sources
        .iter()
        .take(schema.len())
        .enumerate()
        .map(|(table_idx, src)| {
            let target_dt = &schema.field(table_idx).data_type;
            match src {
                FileColumnSource::Direct { file_col_idx } => extract_rg_col_stats_with_order(
                    rg_meta,
                    *file_col_idx,
                    target_dt,
                    Some(file_meta.column_order(*file_col_idx)),
                ),
                FileColumnSource::Promoted {
                    file_col_idx,
                    file_type,
                } => extract_rg_col_stats_with_order(
                    rg_meta,
                    *file_col_idx,
                    file_type,
                    Some(file_meta.column_order(*file_col_idx)),
                )
                .map(|cs| ColumnStats {
                    min: cs.min.and_then(|v| widen_scalar_stat(v, target_dt)),
                    max: cs.max.and_then(|v| widen_scalar_stat(v, target_dt)),
                    null_count: cs.null_count,
                    nan_count: cs.nan_count,
                }),
                FileColumnSource::Lineage { .. } | FileColumnSource::Nested { .. } => None,
                FileColumnSource::Constant(sv) => {
                    if sv.is_null() {
                        Some(ColumnStats {
                            min: None,
                            max: None,
                            null_count: Some(rg_rows as u64),
                            nan_count: None,
                        })
                    } else {
                        Some(ColumnStats::exact(sv.clone()))
                    }
                }
            }
        })
        .collect()
}

/// Physical Parquet leaves required by the scan, after resolving Iceberg field IDs
/// and virtual columns. A leaf used by both a filter and the output is charged once.
pub(crate) fn planned_leaves(
    sources: &[FileColumnSource],
    columns: impl IntoIterator<Item = usize>,
) -> Vec<usize> {
    let mut leaves = Vec::new();
    for column in columns {
        match &sources[column] {
            FileColumnSource::Direct { file_col_idx }
            | FileColumnSource::Promoted { file_col_idx, .. } => leaves.push(*file_col_idx),
            FileColumnSource::Nested {
                leaves: selected, ..
            } => leaves.extend_from_slice(selected),
            FileColumnSource::Lineage { file_col_idx, .. } => leaves.extend(file_col_idx),
            FileColumnSource::Constant(_) => {}
        }
    }
    leaves.sort_unstable();
    leaves.dedup();
    leaves
}
