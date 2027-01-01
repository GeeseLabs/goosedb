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

pub use goose_common::PartitionTransform;

use crate::DataType;
use crate::IrError;

/// The source and partition field names are independent in an Iceberg spec.
#[derive(Debug, Clone, PartialEq, Eq, Hash, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct PartitionConfig {
    pub source_col: String,
    pub partition_field_name: String,
    pub transform: PartitionTransform,
}

/// Typing rules for [`PartitionTransform`] against logical [`DataType`] values.
pub trait PartitionTransformExt {
    fn result_type(self, source: &DataType) -> Result<DataType, IrError>;
}

impl PartitionTransformExt for PartitionTransform {
    fn result_type(self, source: &DataType) -> Result<DataType, IrError> {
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
