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
use goose_ir::PartitionTransform;
use goose_ir::PartitionTransformExt;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::parse_date32;

use crate::IoError;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::glob_hive::HIVE_DEFAULT_PARTITION;
use crate::iceberg::writer::IcebergStagedFile;
use crate::sink::SinkConfig;
use crate::sink::SinkFormat;
use crate::sink::StagedDataFile;

pub(crate) fn partition_column(schema: &Schema, name: &str) -> exn::Result<usize, IoError> {
    if !crate::dataset_layout::is_valid_partition_column_name(name) {
        exn::bail!(IoError::invalid_sql(format!(
            "PARTITION BY column '{name}' would create an empty or hidden Hive partition key"
        )));
    }
    schema.index_of(name).ok_or_else(|| {
        IoError::data_corruption(format!("PARTITION BY column '{name}' not found in schema")).into()
    })
}

pub(crate) fn scalar_to_partition_string(sv: &ScalarValue) -> Option<String> {
    match sv {
        ScalarValue::Null(_) => None,
        ScalarValue::Boolean(b) => Some(b.to_string()),
        ScalarValue::Int32(v) => Some(v.to_string()),
        ScalarValue::Int8(v) => Some(v.to_string()),
        ScalarValue::Int16(v) => Some(v.to_string()),
        ScalarValue::UInt8(v) => Some(v.to_string()),
        ScalarValue::UInt16(v) => Some(v.to_string()),
        ScalarValue::UInt32(v) => Some(v.to_string()),
        ScalarValue::UInt64(v) => Some(v.to_string()),
        ScalarValue::Binary(_) => Some(sv.to_string()),
        ScalarValue::Int64(v) => Some(v.to_string()),
        ScalarValue::Float32(v) => Some(v.to_string()),
        ScalarValue::Decimal128(..) => Some(sv.to_string()),
        ScalarValue::Float64(v) => Some(v.to_string()),
        ScalarValue::Utf8(s) => Some(s.clone()),
        ScalarValue::Date32(days) => {
            let (y, m, d) = goose_ir::civil_from_days(*days);
            Some(format!("{y:04}-{m:02}-{d:02}"))
        }
        ScalarValue::TimestampMicros(us) => {
            let days = us.div_euclid(86_400_000_000) as i32;
            let rem = us.rem_euclid(86_400_000_000);
            let secs = rem / 1_000_000;
            let frac = rem % 1_000_000;
            let h = secs / 3600;
            let m = (secs % 3600) / 60;
            let s = secs % 60;
            let (y, mo, d) = goose_ir::civil_from_days(days);
            if frac == 0 {
                Some(format!("{y:04}-{mo:02}-{d:02} {h:02}:{m:02}:{s:02}"))
            } else {
                Some(format!(
                    "{y:04}-{mo:02}-{d:02} {h:02}:{m:02}:{s:02}.{frac:06}"
                ))
            }
        }
        ScalarValue::Variant(v) => Some(v.to_json_string()),
        _ => Some(sv.to_string()),
    }
}

pub(crate) fn parse_partition_string_to_scalar(
    raw: &str,
    dt: &DataType,
) -> exn::Result<ScalarValue, IoError> {
    match dt {
        DataType::Boolean => raw.parse::<bool>().map(ScalarValue::Boolean).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid boolean partition value '{raw}'"
            )))
        }),
        DataType::Int32 => raw.parse::<i32>().map(ScalarValue::Int32).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Int32 partition value '{raw}'"
            )))
        }),
        DataType::Int64 => raw.parse::<i64>().map(ScalarValue::Int64).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Int64 partition value '{raw}'"
            )))
        }),
        DataType::Float32 => raw.parse::<f32>().map(ScalarValue::Float32).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Float32 partition value '{raw}'"
            )))
        }),
        DataType::Decimal(p, s) => {
            goose_ir::decimal::parse(raw, *p, *s).map_err(|e| exn::Exn::new(IoError::from(e)))
        }
        DataType::Float64 => raw.parse::<f64>().map(ScalarValue::Float64).map_err(|_| {
            exn::Exn::new(IoError::invalid_sql(format!(
                "Invalid Float64 partition value '{raw}'"
            )))
        }),
        DataType::Utf8 => Ok(ScalarValue::Utf8(raw.to_string())),
        DataType::Binary => raw
            .strip_prefix(r"\x")
            .ok_or_else(|| IoError::invalid_sql("Expected a hexadecimal binary partition value"))
            .and_then(|hex| goose_ir::types::decode_hex(hex).map_err(IoError::from))
            .map(ScalarValue::Binary)
            .map_err(Into::into),
        DataType::Int8 => raw.parse::<i8>().map(ScalarValue::Int8).map_err(|_| {
            IoError::invalid_sql(format!("Invalid Int8 partition value '{raw}'")).into()
        }),
        DataType::Int16 => raw.parse::<i16>().map(ScalarValue::Int16).map_err(|_| {
            IoError::invalid_sql(format!("Invalid Int16 partition value '{raw}'")).into()
        }),
        DataType::UInt8 => raw.parse::<u8>().map(ScalarValue::UInt8).map_err(|_| {
            IoError::invalid_sql(format!("Invalid UInt8 partition value '{raw}'")).into()
        }),
        DataType::UInt16 => raw.parse::<u16>().map(ScalarValue::UInt16).map_err(|_| {
            IoError::invalid_sql(format!("Invalid UInt16 partition value '{raw}'")).into()
        }),
        DataType::UInt32 => raw.parse::<u32>().map(ScalarValue::UInt32).map_err(|_| {
            IoError::invalid_sql(format!("Invalid UInt32 partition value '{raw}'")).into()
        }),
        DataType::UInt64 => raw.parse::<u64>().map(ScalarValue::UInt64).map_err(|_| {
            IoError::invalid_sql(format!("Invalid UInt64 partition value '{raw}'")).into()
        }),
        DataType::Date32 => parse_date32(raw)
            .map(ScalarValue::Date32)
            .or_else(|_| raw.parse::<i32>().map(ScalarValue::Date32))
            .map_err(|_| {
                exn::Exn::new(IoError::invalid_sql(format!(
                    "Invalid Date32 partition value '{raw}'"
                )))
            }),
        DataType::TimestampMicros => crate::glob_hive::parse_hive_timestamp_micros(raw)
            .or_else(|| raw.parse::<i64>().ok())
            .map(ScalarValue::TimestampMicros)
            .ok_or_else(|| {
                exn::Exn::new(IoError::invalid_sql(format!(
                    "Invalid TimestampMicros partition value '{raw}'"
                )))
            }),
        DataType::Variant => goose_ir::variant::parse_json(raw)
            .map(ScalarValue::Variant)
            .map_err(|e| {
                exn::Exn::new(IoError::invalid_sql(format!(
                    "Invalid Variant partition value '{raw}': {e}"
                )))
            }),
        DataType::Null => Ok(ScalarValue::Null(DataType::Null)),
        _ => exn::bail!(IoError::invalid_sql(format!(
            "Unsupported partition type {dt}"
        ))),
    }
}

pub(crate) fn escape_hive_partition_value(raw: &str) -> String {
    crate::dataset_layout::escape_hive_partition_value(Some(raw))
}

pub(crate) fn escape_hive_component(raw: &str) -> String {
    crate::dataset_layout::escape_hive_path_name(raw)
}

pub(crate) struct PartitionColumn {
    pub source: usize,
    pub transform: PartitionTransform,
    name: String,
    data_type: DataType,
}

pub(crate) fn partition_columns(
    config: &SinkConfig,
    schema: &Schema,
) -> exn::Result<Vec<PartitionColumn>, IoError> {
    if !config.iceberg_partitions.is_empty()
        && (config.format != SinkFormat::Iceberg || !config.partition_by.is_empty())
    {
        exn::bail!(IoError::invalid_sql(
            "Invalid Iceberg partition specification"
        ));
    }
    let identity = config
        .partition_by
        .iter()
        .map(|name| (name, name, PartitionTransform::Identity));
    let configured = config
        .iceberg_partitions
        .iter()
        .map(|p| (&p.source_col, &p.partition_field_name, p.transform));
    identity
        .chain(configured)
        .map(|(column, name, transform)| {
            let source = schema.index_of(column).ok_or_else(|| {
                IoError::data_corruption(format!(
                    "PARTITION BY column '{column}' not found in schema"
                ))
            })?;
            let source_type = &schema.field(source).data_type;
            let data_type = if config.format == SinkFormat::Iceberg {
                transform.result_type(source_type).map_err(IoError::from)?
            } else {
                source_type.clone()
            };
            Ok(PartitionColumn {
                source,
                transform,
                name: name.clone(),
                data_type,
            })
        })
        .collect()
}

const MAX_ICEBERG_PATH_COMPONENT_BYTES: usize = 200;

fn bound_iceberg_component(encoded: String) -> String {
    if encoded.len() <= MAX_ICEBERG_PATH_COMPONENT_BYTES {
        return encoded;
    }
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for b in encoded.bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let suffix = format!("_{hash:016x}");
    let prefix_len = MAX_ICEBERG_PATH_COMPONENT_BYTES - suffix.len();
    // `encoded` is ASCII (`escape_hive_component` emits only ASCII bytes), so byte slicing is UTF-8
    // safe.
    format!("{}{suffix}", &encoded[..prefix_len])
}

pub(crate) fn format_hive_relative_path(
    partition_by: &[PartitionColumn],
    key: &[Option<String>],
    filename: String,
    bound_components: bool,
) -> (String, Vec<(String, Option<String>)>) {
    let mut partition_values = Vec::with_capacity(partition_by.len());
    let mut rel_parts = Vec::with_capacity(partition_by.len() + 1);
    for (column, val_opt) in partition_by.iter().zip(key.iter()) {
        let col_name = &column.name;
        let encoded_val = match val_opt {
            Some(v) => escape_hive_partition_value(v),
            None => HIVE_DEFAULT_PARTITION.to_string(),
        };
        let encoded_name = escape_hive_component(col_name);
        let segment = format!("{encoded_name}={encoded_val}");
        rel_parts.push(if bound_components {
            bound_iceberg_component(segment)
        } else {
            segment
        });
        partition_values.push((col_name.clone(), val_opt.clone()));
    }
    rel_parts.push(filename);
    (rel_parts.join("/"), partition_values)
}

pub(crate) fn staged_files_to_iceberg(
    partitions: &[PartitionColumn],
    staged_files: Vec<StagedDataFile>,
    remote_mode: bool,
) -> exn::Result<(Vec<IcebergStagedFile>, Vec<ParquetEncodeReport>, u64, u64), IoError> {
    let mut ice_staged = Vec::with_capacity(staged_files.len());
    let mut encode_reports = Vec::with_capacity(staged_files.len());
    let mut rows_written = 0u64;
    let mut bytes_written = 0u64;

    for sf in staged_files {
        let mut part_map = HashMap::with_capacity(sf.partition_values.len());
        if sf.partition_values.len() != partitions.len() {
            exn::bail!(IoError::data_corruption(
                "Incorrect staged Iceberg partition count"
            ));
        }
        for ((col_name, val_opt), column) in sf.partition_values.iter().zip(partitions) {
            if col_name != &column.name {
                exn::bail!(IoError::data_corruption(
                    "Incorrect staged Iceberg partition name"
                ));
            }
            let dt = &column.data_type;
            let typed_val = match val_opt {
                Some(raw) => Some(parse_partition_string_to_scalar(raw, dt)?),
                None => None,
            };
            part_map.insert(col_name.clone(), typed_val);
        }
        rows_written += sf.rows_written;
        bytes_written += sf.bytes_written;
        if let Some(report) = sf.encode_report {
            encode_reports.push(report);
        }
        ice_staged.push(IcebergStagedFile {
            staged_path: sf.staged_path,
            relative_name: sf.relative_path,
            partition_values: part_map,
            rows_written: sf.rows_written,
            bytes_written: sf.bytes_written,
            remote_uri: if remote_mode { sf.remote_uri } else { None },
            precomputed_stats: if remote_mode {
                sf.iceberg_footer_stats
            } else {
                None
            },
        });
    }
    Ok((ice_staged, encode_reports, rows_written, bytes_written))
}
