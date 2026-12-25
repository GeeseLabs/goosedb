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

//! Iceberg partition fields shared by SQL binding and write planning.

use std::fmt;

use crate::DataType;
use crate::IrError;

/// The source and partition field names are independent in an Iceberg spec.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct PartitionConfig {
    pub source_col: String,
    pub partition_field_name: String,
    pub transform: PartitionTransform,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub enum PartitionTransform {
    Identity,
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
    Truncate(u32),
}

impl PartitionTransform {
    pub fn parse(name: &str) -> Option<Self> {
        let name = name.to_ascii_lowercase();
        Some(match name.as_str() {
            "identity" => Self::Identity,
            "year" => Self::Year,
            "month" => Self::Month,
            "day" => Self::Day,
            "hour" => Self::Hour,
            _ => {
                let (kind, argument) = name.strip_suffix(']')?.split_once('[')?;
                let width: u32 = argument.parse().ok()?;
                if width == 0 || width > i32::MAX as u32 {
                    return None;
                }
                match kind {
                    "bucket" => Self::Bucket(width),
                    "truncate" => Self::Truncate(width),
                    _ => return None,
                }
            }
        })
    }

    /// The partition field name used when a statement gives none.
    pub fn default_field_name(self, column: &str) -> String {
        match self {
            Self::Identity => column.to_owned(),
            Self::Bucket(n) => format!("{column}_bucket_{n}"),
            Self::Truncate(n) => format!("{column}_trunc_{n}"),
            _ => format!("{column}_{self}"),
        }
    }

    pub fn result_type(self, source: &DataType) -> Result<DataType, IrError> {
        if let Self::Bucket(n) | Self::Truncate(n) = self
            && !(1..=i32::MAX as u32).contains(&n)
        {
            return Err(IrError::invalid_sql(format!(
                "Iceberg {self} requires a positive 32-bit integer"
            )));
        }
        Ok(match (self, source) {
            (
                Self::Identity,
                DataType::Boolean
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal(..)
                | DataType::Date32
                | DataType::TimestampMicros
                | DataType::Utf8
                | DataType::Binary,
            ) => source.clone(),
            (Self::Year | Self::Month, DataType::Date32 | DataType::TimestampMicros)
            | (Self::Hour, DataType::TimestampMicros)
            | (
                Self::Bucket(_),
                DataType::Int32
                | DataType::Int64
                | DataType::Decimal(..)
                | DataType::Date32
                | DataType::TimestampMicros
                | DataType::Utf8
                | DataType::Binary,
            ) => DataType::Int32,
            (Self::Day, DataType::Date32 | DataType::TimestampMicros) => DataType::Date32,
            (
                Self::Truncate(_),
                DataType::Int32
                | DataType::Int64
                | DataType::Decimal(..)
                | DataType::Utf8
                | DataType::Binary,
            ) => source.clone(),
            _ => {
                return Err(IrError::invalid_sql(format!(
                    "Iceberg partition transform {self} does not support {source}"
                )));
            }
        })
    }
}

impl fmt::Display for PartitionTransform {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Identity => f.write_str("identity"),
            Self::Year => f.write_str("year"),
            Self::Month => f.write_str("month"),
            Self::Day => f.write_str("day"),
            Self::Hour => f.write_str("hour"),
            Self::Bucket(n) => write!(f, "bucket[{n}]"),
            Self::Truncate(n) => write!(f, "truncate[{n}]"),
        }
    }
}
