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

//! Iceberg column statistics from Parquet footers and in-memory batches.

use std::collections::HashMap;
use std::collections::HashSet;
use std::path::Path;

use goose_function::stats::ColumnStats;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::plan::IcebergTemporalType;
use goose_vector::RowVector;
use parquet::basic::ConvertedType;
use parquet::basic::LogicalType;
use parquet::basic::Repetition;
use parquet::basic::TimeUnit;
use parquet::basic::Type as PhysicalType;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;
use parquet::schema::types::ColumnDescriptor;

use crate::IoError;
use crate::iceberg::manifest::LAST_UPDATED_SEQUENCE;
use crate::iceberg::manifest::ROW_ID;
use crate::iceberg::manifest::encode_iceberg_bound;
use crate::iceberg::metadata::IcebergBounds;
use crate::iceberg::metadata::IcebergDataFormat;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::IcebergFieldExt;
use crate::iceberg::metadata::IcebergSchema;
use crate::iceberg::metadata::reject_nested_fields;
use crate::iceberg::nested_parquet::ExpectedIcebergLeaf;
use crate::iceberg::nested_parquet::collect_all_field_ids;
use crate::iceberg::nested_parquet::collect_expected_leaves;
use crate::iceberg::nested_parquet::has_nested_fields;
use crate::iceberg::partition::MICROS_PER_DAY;
use crate::iceberg::stored_type::StoredFieldExt;
use crate::parquet_reader::extract_rg_col_stats_with_order;
use crate::parquet_reader::map_parquet_type;
use crate::pread::PreadFile;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ParquetFooterStats {
    // Keep the logical types validated by the worker across commit retries.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    temporal_types: HashMap<i32, String>,
    pub(crate) column_sizes: HashMap<i32, i64>,
    pub(crate) value_counts: HashMap<i32, i64>,
    pub(crate) null_value_counts: HashMap<i32, i64>,
    #[serde(default)]
    pub(crate) nan_value_counts: HashMap<i32, i64>,
    pub(crate) lower_bounds: HashMap<i32, Vec<u8>>,
    pub(crate) upper_bounds: HashMap<i32, Vec<u8>>,
    pub(crate) split_offsets: Vec<i64>,
    pub(crate) record_count: i64,
}

fn temporal_types(schema: &IcebergSchema) -> exn::Result<HashMap<i32, String>, IoError> {
    Ok(collect_expected_leaves(schema)?
        .into_iter()
        .filter_map(|leaf| Some((leaf.id, leaf.field.temporal_type()?.as_str().to_owned())))
        .collect())
}

pub fn validate_precomputed_footer_stats(
    stats: &ParquetFooterStats,
    ice_schema: &IcebergSchema,
) -> exn::Result<(), IoError> {
    if stats.temporal_types != temporal_types(ice_schema)? {
        exn::bail!(IoError::data_corruption(
            "Precomputed Iceberg footer stats do not match the temporal column types"
        ));
    }
    let valid_ids = collect_all_field_ids(ice_schema)?;
    for &id in stats
        .column_sizes
        .keys()
        .chain(stats.value_counts.keys())
        .chain(stats.null_value_counts.keys())
        .chain(stats.nan_value_counts.keys())
        .chain(stats.lower_bounds.keys())
        .chain(stats.upper_bounds.keys())
    {
        if !valid_ids.contains(&id) {
            return Err(exn::Exn::new(IoError::data_corruption(format!(
                "Precomputed Iceberg footer stats reference unknown field ID {id}"
            ))));
        }
    }
    Ok(())
}

pub(crate) fn compute_parquet_footer_stats(
    parquet_path: &Path,
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<ParquetFooterStats, IoError> {
    let pread = PreadFile::open(parquet_path)?;
    let reader = SerializedFileReader::new(pread).map_err(|e| {
        IoError::data_corruption(format!(
            "Failed to read Parquet footer for Iceberg stats {}: {e}",
            parquet_path.display()
        ))
    })?;
    compute_parquet_footer_stats_from_metadata(reader.metadata(), schema, ice_schema)
}

pub(crate) fn compute_parquet_footer_stats_from_metadata(
    meta: &parquet::file::metadata::ParquetMetaData,
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<ParquetFooterStats, IoError> {
    let leaves = staged_leaf_columns(meta, schema, ice_schema)?;
    let num_leaves = leaves.len();

    let mut mins: Vec<Option<ScalarValue>> = vec![None; num_leaves];
    let mut maxs: Vec<Option<ScalarValue>> = vec![None; num_leaves];
    let mut nans = vec![Some(0i64); num_leaves];
    let mut nulls: Vec<i64> = vec![0; num_leaves];
    // A file-level bound or null count is only valid when every RowGroup reports it.
    // Merging the RowGroups that do would narrow the bounds and prune matching rows.
    let mut min_incomplete = vec![false; num_leaves];
    let mut max_incomplete = vec![false; num_leaves];
    let mut nulls_incomplete = vec![false; num_leaves];
    let mut col_sizes: Vec<i64> = vec![0; num_leaves];
    let mut val_counts: Vec<i64> = vec![0; num_leaves];
    let mut split_offsets = Vec::with_capacity(meta.num_row_groups());
    let mut total_rows = 0i64;

    for rg_idx in 0..meta.num_row_groups() {
        let rg = meta.row_group(rg_idx);
        total_rows += rg.num_rows();
        if let Some(first_col) = rg.columns().first() {
            let off = first_col.byte_range().0 as i64;
            if off > 0 {
                split_offsets.push(off);
            }
        }
        for (leaf_idx, (leaf, positions)) in leaves.iter().enumerate() {
            let file_idx = positions.start;
            let col_meta = rg.column(file_idx);
            for pos in positions.clone() {
                col_sizes[leaf_idx] += rg.column(pos).compressed_size();
            }
            val_counts[leaf_idx] += col_meta.num_values();
            let column = extract_rg_col_stats_with_order(
                rg,
                file_idx,
                &leaf.ir_type,
                Some(meta.file_metadata().column_order(file_idx)),
            );
            // A missing bound in just one group leaves its time values unverified.
            if !leaf.repeated {
                validate_time_bounds(&leaf.field, rg.num_rows(), column.as_ref())?;
            }
            let nan_count = column.as_ref().and_then(|cs| cs.nan_count);
            nans[leaf_idx] =
                nans[leaf_idx].and_then(|n| n.checked_add(i64::try_from(nan_count?).ok()?));
            let (min, max, null_count) =
                column.map_or((None, None, None), |cs| (cs.min, cs.max, cs.null_count));
            let null_count = null_count.and_then(|nc| i64::try_from(nc).ok());
            match null_count {
                Some(nc) => nulls[leaf_idx] = nulls[leaf_idx].saturating_add(nc),
                None => nulls_incomplete[leaf_idx] = true,
            }
            if leaf.repeated {
                min_incomplete[leaf_idx] = true;
                max_incomplete[leaf_idx] = true;
                continue;
            }
            // A RowGroup known to hold only nulls has no bound to report.
            let all_null = null_count.is_some_and(|nc| nc >= col_meta.num_values());
            match min.filter(|v| !is_nan_scalar(v)) {
                Some(mn) => {
                    mins[leaf_idx] = Some(match mins[leaf_idx].take() {
                        Some(prev) if prev <= mn => prev,
                        _ => mn,
                    });
                }
                None if !all_null => min_incomplete[leaf_idx] = true,
                None => {}
            }
            match max.filter(|v| !is_nan_scalar(v)) {
                Some(mx) => {
                    maxs[leaf_idx] = Some(match maxs[leaf_idx].take() {
                        Some(prev) if prev >= mx => prev,
                        _ => mx,
                    });
                }
                None if !all_null => max_incomplete[leaf_idx] = true,
                None => {}
            }
        }
    }

    let mut column_sizes = HashMap::new();
    let mut value_counts = HashMap::new();
    let mut lower = HashMap::new();
    let mut upper = HashMap::new();
    let mut null_map = HashMap::new();
    let mut nan_value_counts = HashMap::new();

    for (leaf_idx, (leaf, _)) in leaves.iter().enumerate() {
        let fid = leaf.id;
        column_sizes.insert(fid, col_sizes[leaf_idx]);
        value_counts.insert(fid, val_counts[leaf_idx]);
        if leaf.ir_type.is_float()
            && let Some(n) = nans[leaf_idx]
        {
            nan_value_counts.insert(fid, n);
        }
        if !nulls_incomplete[leaf_idx] {
            null_map.insert(fid, nulls[leaf_idx]);
        }
        if !leaf.repeated {
            let min = mins[leaf_idx]
                .as_ref()
                .filter(|_| !min_incomplete[leaf_idx]);
            if let Some(mn) = min.and_then(|v| leaf.field.encode_bound(v, false)) {
                lower.insert(fid, mn);
            }
            let max = maxs[leaf_idx]
                .as_ref()
                .filter(|_| !max_incomplete[leaf_idx]);
            if let Some(mx) = max.and_then(|v| leaf.field.encode_bound(v, true)) {
                upper.insert(fid, mx);
            }
        }
    }

    Ok(ParquetFooterStats {
        temporal_types: temporal_types(ice_schema)?,
        column_sizes,
        value_counts,
        null_value_counts: null_map,
        nan_value_counts,
        lower_bounds: lower,
        upper_bounds: upper,
        split_offsets,
        record_count: total_rows,
    })
}

/// Iceberg statistics of a staged data file, read from its Parquet footer or `.goose` catalog
/// as its extension indicates.
pub fn compute_data_file_stats(
    path: &Path,
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<ParquetFooterStats, IoError> {
    match IcebergDataFormat::of_path(&path.to_string_lossy()) {
        IcebergDataFormat::Parquet => compute_parquet_footer_stats(path, schema, ice_schema),
        IcebergDataFormat::Goose => compute_goose_file_stats(path, schema, ice_schema),
    }
}

/// Iceberg statistics of a staged `.goose` data file, from the column summaries in its
/// catalog. Only the catalog is read.
pub(crate) fn compute_goose_file_stats(
    path: &Path,
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<ParquetFooterStats, IoError> {
    let file = crate::goose_db::GooseFile::open_location(
        &path.to_string_lossy(),
        crate::credentials::StorageCredentials::default(),
    )?;
    let table = file.open_table("staged");
    let file_schema = goose_vector::TableSource::schema(&table).clone();
    goose_file_stats(
        table.total_rows()?,
        &file_schema,
        &table.column_summaries()?,
        schema,
        ice_schema,
    )
}

/// Builds Iceberg statistics from the file-level column summaries of a `.goose` data file.
///
/// Each stored column must carry the field ID of a column of `ice_schema` with the type the
/// commit expects; row lineage columns are skipped. Iceberg value counts include nulls, so
/// every column reports `record_count` values.
pub fn goose_file_stats(
    record_count: u64,
    file_schema: &Schema,
    columns: &[(u32, u64, ColumnStats)],
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<ParquetFooterStats, IoError> {
    reject_nested_fields(&ice_schema.fields)?;
    let record_count = i64::try_from(record_count)
        .map_err(|_| IoError::overflow("Goose data file row count exceeds i64"))?;
    if columns.len() != file_schema.len() {
        exn::bail!(IoError::data_corruption(
            "Goose data file column summaries do not match its schema"
        ));
    }
    let mut covered = vec![false; ice_schema.fields.len()];
    let mut stats = ParquetFooterStats {
        temporal_types: temporal_types(ice_schema)?,
        column_sizes: HashMap::new(),
        value_counts: HashMap::new(),
        null_value_counts: HashMap::new(),
        nan_value_counts: HashMap::new(),
        lower_bounds: HashMap::new(),
        upper_bounds: HashMap::new(),
        split_offsets: Vec::new(),
        record_count,
    };
    for (field, (id, storage_bytes, column)) in file_schema.fields.iter().zip(columns) {
        let id = i32::try_from(*id)
            .map_err(|_| IoError::data_corruption("Goose field ID exceeds the Iceberg range"))?;
        if matches!(id, ROW_ID | LAST_UPDATED_SEQUENCE) {
            if field.data_type != DataType::Int64 {
                exn::bail!(IoError::internal(
                    "Iceberg row lineage columns must have type long"
                ));
            }
            continue;
        }
        let index = ice_schema
            .fields
            .iter()
            .position(|f| f.id == id)
            .filter(|&index| index < schema.len())
            .ok_or_else(|| {
                IoError::internal(format!("Unexpected staged Iceberg column '{}'", field.name))
            })?;
        if std::mem::replace(&mut covered[index], true) {
            exn::bail!(IoError::data_corruption(
                "Duplicate field ID in staged Goose data file"
            ));
        }
        if schema.fields[index].data_type != field.data_type {
            exn::bail!(IoError::internal(format!(
                "Incorrect staged Iceberg type for '{}'",
                field.name
            )));
        }
        validate_time_bounds(&ice_schema.fields[index], record_count, Some(column))?;
        stats
            .column_sizes
            .insert(id, i64::try_from(*storage_bytes).unwrap_or(i64::MAX));
        stats.value_counts.insert(id, record_count);
        if let Some(nulls) = column.null_count.and_then(|n| i64::try_from(n).ok()) {
            stats.null_value_counts.insert(id, nulls);
        }
        let encode = |v: &Option<ScalarValue>, is_upper: bool| {
            v.as_ref()
                .filter(|v| !is_nan_scalar(v))
                .and_then(|v| match (v, is_upper) {
                    (ScalarValue::Float32(f), false) if *f == 0.0 => {
                        encode_iceberg_bound(&ScalarValue::Float32(-0.0))
                    }
                    (ScalarValue::Float32(f), true) if *f == 0.0 => {
                        encode_iceberg_bound(&ScalarValue::Float32(0.0))
                    }
                    (ScalarValue::Float64(f), false) if *f == 0.0 => {
                        encode_iceberg_bound(&ScalarValue::Float64(-0.0))
                    }
                    (ScalarValue::Float64(f), true) if *f == 0.0 => {
                        encode_iceberg_bound(&ScalarValue::Float64(0.0))
                    }
                    _ => ice_schema.fields[index].encode_bound(v, is_upper),
                })
        };
        if let Some(bound) = encode(&column.min, false) {
            stats.lower_bounds.insert(id, bound);
        }
        if let Some(bound) = encode(&column.max, true) {
            stats.upper_bounds.insert(id, bound);
        }
    }
    if covered.contains(&false) {
        exn::bail!(IoError::data_corruption(
            "Staged Goose file is missing Iceberg columns"
        ));
    }
    Ok(stats)
}

fn validate_time_bounds(
    field: &IcebergField,
    rows: i64,
    column: Option<&ColumnStats>,
) -> exn::Result<(), IoError> {
    if field.temporal_type() != Some(IcebergTemporalType::Time) || rows == 0 {
        return Ok(());
    }
    let valid = column.is_some_and(|stats| match (&stats.min, &stats.max) {
        (None, None) => stats.null_count.and_then(|n| i64::try_from(n).ok()) == Some(rows),
        (Some(ScalarValue::Int64(lo)), Some(ScalarValue::Int64(hi))) => {
            0 <= *lo && lo <= hi && *hi < MICROS_PER_DAY
        }
        _ => false,
    });
    if !valid {
        exn::bail!(IoError::data_corruption(format!(
            "Staged Iceberg TIME column '{}' requires bounds within one day",
            field.name
        )));
    }
    Ok(())
}

fn validate_temporal_annotation(
    column: &ColumnDescriptor,
    target: Option<IcebergTemporalType>,
) -> exn::Result<(), IoError> {
    let logical = column.logical_type_ref();
    let converted = column.converted_type();
    let compatible = if let Some(ty) = target {
        // A legacy annotation alone does not specify the required UTC adjustment flag.
        let expected = match ty {
            IcebergTemporalType::Time => LogicalType::time(false, TimeUnit::MICROS),
            IcebergTemporalType::Timestamp => LogicalType::timestamp(false, TimeUnit::MICROS),
            IcebergTemporalType::Timestamptz => LogicalType::timestamp(true, TimeUnit::MICROS),
            IcebergTemporalType::TimestampNs => LogicalType::timestamp(false, TimeUnit::NANOS),
            IcebergTemporalType::TimestamptzNs => LogicalType::timestamp(true, TimeUnit::NANOS),
        };
        logical == Some(&expected)
            && (converted == ConvertedType::NONE
                || converted == ConvertedType::from(Some(expected)))
    } else {
        !matches!(
            logical,
            Some(LogicalType::Time(_) | LogicalType::Timestamp(_))
        ) && !matches!(
            converted,
            ConvertedType::TIME_MILLIS
                | ConvertedType::TIME_MICROS
                | ConvertedType::TIMESTAMP_MILLIS
                | ConvertedType::TIMESTAMP_MICROS
        )
    };
    if !compatible {
        let expected = target.map_or(
            "no time or timestamp annotation",
            IcebergTemporalType::as_str,
        );
        exn::bail!(IoError::data_corruption(format!(
            "Incorrect Parquet logical type for staged Iceberg column '{}': \
             expected {expected}, got {logical:?} ({converted:?})",
            column.name()
        )));
    }
    Ok(())
}

/// Maps each primitive leaf of `ice_schema` (including leaves inside nested `struct`, `list`,
/// and `map` columns) to its leaf column position in a staged Parquet file.
///
/// Columns match by Parquet field ID when the file carries IDs, and otherwise by position and
/// name (for flat schemas). Row lineage columns are skipped. Every leaf must have the exact
/// physical and logical type the commit expects.
fn staged_leaf_columns(
    meta: &parquet::file::metadata::ParquetMetaData,
    schema: &Schema,
    ice_schema: &IcebergSchema,
) -> exn::Result<Vec<(ExpectedIcebergLeaf, std::ops::Range<usize>)>, IoError> {
    if schema.len() < ice_schema.fields.len() {
        exn::bail!(IoError::data_corruption(format!(
            "Iceberg staged schema width ({}) is narrower than commit schema ({})",
            schema.len(),
            ice_schema.fields.len()
        )));
    }
    let nested = has_nested_fields(&ice_schema.fields);
    let expected_leaves = collect_expected_leaves(ice_schema)?;
    let desc = meta.file_metadata().schema_descr();
    let pq_cols = desc.columns();
    let parents = goose_parquet::variant::leaf_parents(desc.root_schema());
    let has_ids = pq_cols
        .iter()
        .any(|c| c.self_type().get_basic_info().has_id())
        || parents.iter().any(|p| p.get_basic_info().has_id());
    if nested && !has_ids {
        exn::bail!(IoError::data_corruption(
            "Staged Parquet file with nested Iceberg columns must carry Parquet field IDs"
        ));
    }
    let mut leaf_positions = vec![None; expected_leaves.len()];
    let mut seen_ids = HashSet::new();
    for (pos, col) in pq_cols.iter().enumerate() {
        let parent = parents[pos];
        let variant = matches!(
            parent.get_basic_info().logical_type_ref(),
            Some(LogicalType::Variant(_))
        );
        let info = if variant {
            let children = parent.get_fields();
            if children.len() != 2
                || children
                    .iter()
                    .zip(["metadata", "value"])
                    .any(|(child, name)| {
                        child.name() != name
                            || !child.is_primitive()
                            || child.get_physical_type() != PhysicalType::BYTE_ARRAY
                            || child.get_basic_info().repetition() != Repetition::REQUIRED
                            || child.get_basic_info().logical_type_ref().is_some()
                            || child.get_basic_info().has_id()
                    })
            {
                exn::bail!(IoError::data_corruption(
                    "Invalid staged Parquet VARIANT group"
                ));
            }
            if col.name() == "value" {
                continue;
            }
            parent.get_basic_info()
        } else {
            col.self_type().get_basic_info()
        };
        let index = if has_ids {
            if !info.has_id() || !seen_ids.insert(info.id()) {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Missing or duplicate Parquet field ID in staged Iceberg file",
                )));
            }
            if matches!(info.id(), ROW_ID | LAST_UPDATED_SEQUENCE) {
                validate_temporal_annotation(col, None)?;
                if map_parquet_type(col)? != DataType::Int64 {
                    return Err(exn::Exn::new(IoError::internal(
                        "Iceberg row lineage columns must have type long",
                    )));
                }
                continue;
            }
            expected_leaves.iter().position(|leaf| leaf.id == info.id())
        } else {
            expected_leaves
                .get(pos)
                .filter(|leaf| {
                    leaf.field.name == col.name() && i32::try_from(pos + 1).ok() == Some(leaf.id)
                })
                .map(|_| pos)
        }
        .ok_or_else(|| {
            IoError::internal(format!("Unexpected staged Iceberg column '{}'", col.name()))
        })?;
        let leaf = &expected_leaves[index];
        if variant {
            if leaf.ir_type != DataType::Variant {
                exn::bail!(IoError::data_corruption(
                    "Unexpected staged Parquet VARIANT"
                ));
            }
            leaf_positions[index] = Some(pos..pos + 2);
            continue;
        }
        validate_temporal_annotation(col, leaf.field.temporal_type())?;
        let matches_storage = match leaf.field.stored_type() {
            Some(stored) => stored.is_staged_as(col),
            None => col.logical_type_ref() != Some(&LogicalType::Uuid),
        };
        if !matches_storage {
            exn::bail!(IoError::data_corruption(format!(
                "Incorrect Parquet storage for staged Iceberg column '{}' of type {}",
                leaf.field.name, leaf.field.ty
            )));
        }
        let actual_dt = map_parquet_type(col)?;
        let compatible = actual_dt == leaf.ir_type
            || (actual_dt == DataType::Utf8 && leaf.ir_type == DataType::Variant);
        if !compatible {
            return Err(exn::Exn::new(IoError::internal(format!(
                "Incorrect staged Iceberg type for '{}'",
                col.name()
            ))));
        }
        leaf_positions[index] = Some(pos..pos + 1);
    }
    expected_leaves
        .into_iter()
        .zip(leaf_positions)
        .map(|(leaf, pos)| {
            pos.map(|p| (leaf, p)).ok_or_else(|| {
                exn::Exn::new(IoError::data_corruption(
                    "Staged Parquet file is missing Iceberg columns",
                ))
            })
        })
        .collect()
}

pub(crate) fn is_nan_scalar(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Float32(v) => v.is_nan(),
        ScalarValue::Float64(v) => v.is_nan(),
        _ => false,
    }
}

pub(crate) type ColumnBounds = (
    HashMap<i32, Vec<u8>>,
    HashMap<i32, Vec<u8>>,
    HashMap<i32, i64>,
    HashMap<i32, i64>,
);

pub(crate) fn compute_batch_bounds(schema: &Schema, batch: &RowVector) -> ColumnBounds {
    let mut lower = HashMap::new();
    let mut upper = HashMap::new();
    let mut nulls = HashMap::new();
    let mut nans = HashMap::new();

    for col_idx in 0..schema.len() {
        let field_id = (col_idx + 1) as i32;
        let col = batch.column(col_idx);
        let mut min_v: Option<ScalarValue> = None;
        let mut max_v: Option<ScalarValue> = None;
        let mut null_cnt = 0i64;
        let mut nan_cnt = 0i64;
        for r in 0..batch.num_rows {
            let sv = col.get_scalar(r);
            if sv.is_null() {
                null_cnt += 1;
            } else if is_nan_scalar(&sv) {
                nan_cnt += 1;
            } else {
                min_v = Some(match min_v {
                    Some(prev) if prev <= sv => prev,
                    _ => sv.clone(),
                });
                max_v = Some(match max_v {
                    Some(prev) if prev >= sv => prev,
                    _ => sv,
                });
            }
        }
        nulls.insert(field_id, null_cnt);
        if schema.field(col_idx).data_type.is_float() {
            nans.insert(field_id, nan_cnt);
        }
        if let Some(mn) = min_v.and_then(|v| encode_iceberg_bound(&v)) {
            lower.insert(field_id, mn);
        }
        if let Some(mx) = max_v.and_then(|v| encode_iceberg_bound(&v)) {
            upper.insert(field_id, mx);
        }
    }

    (lower, upper, nulls, nans)
}
