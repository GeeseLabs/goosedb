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

//! Iceberg partition values for data files and projected scan predicates, delegating
//! transform evaluation and Murmur3 hashing to `goose_iceberg_spec::transform`.

use goose_iceberg_spec::Literal;
use goose_iceberg_spec::transform::Transform as SpecTransform;
use goose_ir::PartitionTransform;
use goose_ir::ScalarValue;

use crate::IoError;

pub const MICROS_PER_DAY: i64 = 86_400_000_000;
pub(crate) const MICROS_PER_HOUR: i64 = 3_600_000_000;

fn to_spec_transform(transform: PartitionTransform) -> Option<SpecTransform> {
    match transform {
        PartitionTransform::Identity => Some(SpecTransform::Identity),
        PartitionTransform::Year => Some(SpecTransform::Year),
        PartitionTransform::Month => Some(SpecTransform::Month),
        PartitionTransform::Day => Some(SpecTransform::Day),
        PartitionTransform::Hour => Some(SpecTransform::Hour),
        PartitionTransform::Bucket(n) if n > 0 => Some(SpecTransform::Bucket(n)),
        PartitionTransform::Truncate(n) if n > 0 => Some(SpecTransform::Truncate(n)),
        _ => None,
    }
}

pub(crate) fn scalar_to_transform_literal(value: &ScalarValue) -> Option<Literal> {
    Some(match value {
        ScalarValue::Int32(v) => Literal::Int(*v),
        ScalarValue::Int64(v) => Literal::Long(*v),
        ScalarValue::Date32(v) => Literal::Date(*v),
        ScalarValue::TimestampMicros(v) => Literal::Timestamp(*v),
        ScalarValue::Decimal128(v, _, _) => Literal::Decimal(*v),
        ScalarValue::Utf8(s) => Literal::String(s.clone()),
        ScalarValue::Binary(b) => Literal::Binary(b.clone()),
        _ => return None,
    })
}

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
    let spec_transform = to_spec_transform(transform).ok_or_else(invalid)?;
    let decimal_meta = match value {
        ScalarValue::Decimal128(_, p, s) => Some((p, s)),
        _ => None,
    };
    let literal = scalar_to_transform_literal(&value).ok_or_else(invalid)?;
    let transformed = spec_transform.apply(&literal).map_err(|err| {
        if err.to_string().contains("overflow") {
            overflow()
        } else {
            invalid()
        }
    })?;
    Ok(match transformed {
        Literal::Int(v) => ScalarValue::Int32(v),
        Literal::Long(v) => ScalarValue::Int64(v),
        Literal::Date(v) => ScalarValue::Date32(v),
        Literal::Decimal(v) => {
            let (p, s) = decimal_meta.ok_or_else(invalid)?;
            goose_ir::decimal::checked(v, p, s).map_err(IoError::from)?
        }
        Literal::String(s) => ScalarValue::Utf8(s),
        Literal::Binary(b) => ScalarValue::Binary(b),
        _ => return Err(invalid().into()),
    })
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
