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

//! Iceberg partition values for data files and projected scan predicates.

use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;
use goose_ir::civil_from_days;

use crate::IoError;

pub const MICROS_PER_DAY: i64 = 86_400_000_000;
pub(crate) const MICROS_PER_HOUR: i64 = 3_600_000_000;

/// The spec has been validated against the source schema before processing rows.
pub fn transform_value(
    transform: PartitionTransform,
    value: ScalarValue,
) -> exn::Result<ScalarValue, IoError> {
    if transform == PartitionTransform::Identity {
        return Ok(value);
    }
    if let ScalarValue::Null(dt) = value {
        return Ok(ScalarValue::Null(
            transform.result_type(&dt).map_err(IoError::from)?,
        ));
    }
    let invalid = || {
        IoError::invalid_sql(format!(
            "Invalid input for Iceberg partition transform {transform}"
        ))
    };
    let overflow =
        || IoError::overflow(format!("Iceberg partition transform {transform} overflow"));
    Ok(match transform {
        PartitionTransform::Identity => value,
        PartitionTransform::Year | PartitionTransform::Month | PartitionTransform::Day => {
            let days = match value {
                ScalarValue::Date32(d) => d,
                ScalarValue::TimestampMicros(us) => us.div_euclid(MICROS_PER_DAY) as i32,
                _ => return Err(invalid().into()),
            };
            if transform == PartitionTransform::Day {
                return Ok(ScalarValue::Date32(days));
            }
            let (year, month, _) = civil_from_days(days);
            let years = year - 1970;
            ScalarValue::Int32(if transform == PartitionTransform::Year {
                years
            } else {
                years * 12 + month as i32 - 1
            })
        }
        PartitionTransform::Hour => {
            let ScalarValue::TimestampMicros(us) = value else {
                return Err(invalid().into());
            };
            ScalarValue::Int32(
                i32::try_from(us.div_euclid(MICROS_PER_HOUR)).map_err(|_| overflow())?,
            )
        }
        PartitionTransform::Bucket(n) if n > 0 => {
            let hash = partition_hash(&value).ok_or_else(invalid)?;
            ScalarValue::Int32(((hash & 0x7fff_ffff) % n) as i32)
        }
        PartitionTransform::Truncate(width) if width > 0 => {
            let floor = |n: i128| {
                n.checked_sub(n.rem_euclid(i128::from(width)))
                    .ok_or_else(overflow)
            };
            match value {
                ScalarValue::Int32(n) => {
                    ScalarValue::Int32(i32::try_from(floor(n.into())?).map_err(|_| overflow())?)
                }
                ScalarValue::Int64(n) => {
                    ScalarValue::Int64(i64::try_from(floor(n.into())?).map_err(|_| overflow())?)
                }
                ScalarValue::Decimal128(n, p, s) => {
                    goose_ir::decimal::checked(floor(n)?, p, s).map_err(IoError::from)?
                }
                ScalarValue::Utf8(mut s) => {
                    if let Some((end, _)) = s.char_indices().nth(width as usize) {
                        s.truncate(end);
                    }
                    ScalarValue::Utf8(s)
                }
                ScalarValue::Binary(mut b) => {
                    b.truncate(width as usize);
                    ScalarValue::Binary(b)
                }
                _ => return Err(invalid().into()),
            }
        }
        _ => return Err(invalid().into()),
    })
}

pub(crate) fn partition_hash(value: &ScalarValue) -> Option<u32> {
    let hash = match value {
        ScalarValue::Int32(value) | ScalarValue::Date32(value) => {
            goose_iceberg_spec::transform::murmur3(&i64::from(*value).to_le_bytes())
        }
        ScalarValue::Int64(value) | ScalarValue::TimestampMicros(value) => {
            goose_iceberg_spec::transform::murmur3(&value.to_le_bytes())
        }
        ScalarValue::Decimal128(value, _, _) => {
            goose_iceberg_spec::transform::murmur3(&goose_ir::decimal::minimal_be_bytes(*value))
        }
        ScalarValue::Utf8(value) => goose_iceberg_spec::transform::murmur3(value.as_bytes()),
        ScalarValue::Binary(value) => goose_iceberg_spec::transform::murmur3(value),
        _ => return None,
    };
    Some(hash)
}

/// Keep partition fields typed in the sink and use Iceberg transform names on the wire.
pub(crate) mod serde_fields {
    pub(crate) fn serialize<S: serde::Serializer>(
        fields: &[goose_ir::PartitionConfig],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(fields.iter().map(|field| {
            (
                &field.source_col,
                &field.partition_field_name,
                field.transform.to_string(),
            )
        }))
    }

    pub(crate) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<goose_ir::PartitionConfig>, D::Error> {
        <Vec<(String, String, String)> as serde::Deserialize>::deserialize(deserializer)?
            .into_iter()
            .map(|(source_col, partition_field_name, transform)| {
                Ok(goose_ir::PartitionConfig {
                    source_col,
                    partition_field_name,
                    transform: goose_ir::PartitionTransform::parse(&transform).ok_or_else(
                        || serde::de::Error::custom("Invalid Iceberg partition transform"),
                    )?,
                })
            })
            .collect()
    }
}
