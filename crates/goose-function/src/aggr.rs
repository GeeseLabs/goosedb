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

//! Aggregate and window function descriptors registered in [`FuncRegistry`](crate::FuncRegistry).

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::WindowFunc;

use crate::error::FunctionError;

/// Returns the lowest sketch precision that meets the requested standard error.
pub fn approx_distinct_precision(error: f64) -> Option<u8> {
    (0.0040625..=0.26)
        .contains(&error)
        .then(|| (4..=16).find(|&precision| 1.04 / f64::from(1_u32 << precision).sqrt() <= error))
        .flatten()
}

#[derive(Debug, Clone)]
pub struct AggregateDescriptor {
    pub func: AggFunc,
    pub name: &'static str,
    pub nullable: bool,
}

impl AggregateDescriptor {
    pub fn resolve_return_type(
        &self,
        arg_types: &[DataType],
    ) -> exn::Result<DataType, FunctionError> {
        match self.func {
            AggFunc::Count => {
                if arg_types.len() > 1 {
                    exn::bail!(FunctionError::invalid_sql("COUNT expects 0 or 1 argument"));
                }
                Ok(DataType::Int64)
            }
            AggFunc::Sum => {
                let [arg] = arg_types else {
                    exn::bail!(FunctionError::invalid_sql("SUM requires 1 argument"));
                };
                match arg {
                    DataType::Decimal(_, s) => Ok(DataType::Decimal(38, *s)),
                    dt if dt.is_signed_integer() => Ok(DataType::Int64),
                    dt if dt.is_unsigned_integer() => Ok(DataType::UInt64),
                    DataType::Float32 | DataType::Float64 => Ok(DataType::Float64),
                    DataType::Null => Ok(DataType::Null),
                    other => exn::bail!(FunctionError::type_mismatch(format!(
                        "SUM does not support argument type {other}"
                    ))),
                }
            }
            AggFunc::Min | AggFunc::Max => {
                let [arg] = arg_types else {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{} requires 1 argument",
                        self.name
                    )));
                };
                Ok(arg.clone())
            }
            AggFunc::AnyValue if arg_types.len() == 1 => Ok(arg_types[0].clone()),
            AggFunc::ArgMax | AggFunc::ArgMin if arg_types.len() == 2 => Ok(arg_types[0].clone()),
            AggFunc::BoolAnd | AggFunc::BoolOr
                if matches!(arg_types, [DataType::Boolean | DataType::Null]) =>
            {
                Ok(DataType::Boolean)
            }
            AggFunc::StringAgg
                if matches!(
                    arg_types,
                    [DataType::Utf8] | [DataType::Utf8, DataType::Utf8]
                ) =>
            {
                Ok(DataType::Utf8)
            }
            AggFunc::ArrayAgg if arg_types.len() == 1 => Ok(DataType::Variant),
            AggFunc::JsonObjectAgg if matches!(arg_types, [DataType::Utf8 | DataType::Null, _]) => {
                Ok(DataType::Variant)
            }
            AggFunc::ApproxCountDistinct if matches!(arg_types, [_] | [_, DataType::Float64]) => {
                Ok(DataType::Int64)
            }
            AggFunc::ApproxPercentile | AggFunc::ApproxQuantile if matches!(arg_types, [t, DataType::Float64] if t.is_numeric() || *t == DataType::Null) => {
                Ok(DataType::Float64)
            }
            AggFunc::ApproxQuantiles
                if matches!(
                    arg_types,
                    [t, DataType::Variant | DataType::Null]
                        if t.is_numeric() || *t == DataType::Null
                ) =>
            {
                Ok(DataType::Variant)
            }
            AggFunc::BitAndAgg | AggFunc::BitOrAgg | AggFunc::BitXorAgg if matches!(arg_types, [t] if t.is_integer() || *t == DataType::Null) => {
                Ok(arg_types[0].clone())
            }
            AggFunc::Median
                if matches!(arg_types, [DataType::Date32 | DataType::TimestampMicros]) =>
            {
                Ok(arg_types[0].clone())
            }
            AggFunc::Median if matches!(arg_types, [t] if t.is_numeric() || *t == DataType::Null) => {
                Ok(DataType::Float64)
            }
            AggFunc::Mode if arg_types.len() == 1 => Ok(arg_types[0].clone()),
            AggFunc::PercentileDisc if matches!(arg_types, [_, DataType::Float64]) => {
                Ok(arg_types[0].clone())
            }
            AggFunc::PercentileCont if matches!(arg_types, [t, DataType::Float64] if t.is_numeric() || *t == DataType::Null) => {
                Ok(DataType::Float64)
            }
            f if f.uses_moments() => {
                let arity = if f.uses_pairs() { 2 } else { 1 };
                if arg_types.len() != arity
                    || !arg_types
                        .iter()
                        .all(|t| t.is_numeric() || *t == DataType::Null)
                {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{} expects {arity} numeric arguments",
                        self.name
                    )));
                }
                Ok(DataType::Float64)
            }
            AggFunc::Avg | AggFunc::StddevSamp => {
                let [arg] = arg_types else {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{} requires 1 argument",
                        self.name
                    )));
                };
                if !arg.is_numeric() && *arg != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "{} does not support argument type {arg}",
                        self.name
                    )));
                }
                Ok(DataType::Float64)
            }
            _ => exn::bail!(FunctionError::invalid_sql(format!(
                "Invalid arguments for {}",
                self.name
            ))),
        }
    }

    /// Canonical partial-aggregate state schema for two-phase / distributed aggregation.
    pub fn state_schema(&self, arg_types: &[DataType]) -> exn::Result<Schema, FunctionError> {
        let ret = self.resolve_return_type(arg_types)?;
        Ok(match self.func {
            AggFunc::Count => Schema::new(vec![Field::new("count", DataType::Int64, false)]),
            AggFunc::Sum if matches!(ret, DataType::Int32 | DataType::Int64) => Schema::new(vec![
                Field::new("sum_lo", DataType::Int64, true),
                Field::new("sum_hi", DataType::Int64, true),
            ]),
            AggFunc::Sum => Schema::new(vec![Field::new("sum", ret, true)]),
            AggFunc::Min => Schema::new(vec![Field::new("min", ret, true)]),
            AggFunc::Max => Schema::new(vec![Field::new("max", ret, true)]),
            AggFunc::Avg => Schema::new(vec![
                Field::new("sum", DataType::Float64, true),
                Field::new("count", DataType::Int64, false),
            ]),
            f if f.uses_moments() => {
                Schema::new(vec![Field::new("moments", DataType::Binary, false)])
            }
            AggFunc::Mode | AggFunc::PercentileDisc => {
                Schema::new(vec![Field::new("ordered", DataType::Binary, false)])
            }
            AggFunc::StddevSamp => Schema::new(vec![
                Field::new("count", DataType::Int64, false),
                Field::new("mean", DataType::Float64, false),
                Field::new("m2", DataType::Float64, false),
            ]),
            AggFunc::ArgMax | AggFunc::ArgMin => Schema::new(vec![
                Field::new("value", ret, true),
                Field::new("order", arg_types[1].clone(), true),
            ]),
            AggFunc::StringAgg => Schema::new(vec![
                Field::new("joined", DataType::Utf8, true),
                Field::new("separator", DataType::Utf8, true),
            ]),
            AggFunc::ApproxCountDistinct => {
                Schema::new(vec![Field::new("hll", DataType::Variant, true)])
            }
            AggFunc::ApproxPercentile | AggFunc::ApproxQuantiles => {
                Schema::new(vec![Field::new("tdigest", DataType::Binary, false)])
            }
            AggFunc::ApproxQuantile => {
                Schema::new(vec![Field::new("sketch", DataType::Binary, false)])
            }
            AggFunc::JsonObjectAgg => {
                Schema::new(vec![Field::new("object", DataType::Variant, true)])
            }
            AggFunc::BitAndAgg | AggFunc::BitOrAgg | AggFunc::BitXorAgg => {
                Schema::new(vec![Field::new("value", ret, true)])
            }
            AggFunc::Median | AggFunc::PercentileCont => exn::bail!(FunctionError::invalid_sql(
                "Holistic aggregates have no partial state"
            )),
            _ => Schema::new(vec![Field::new("value", ret, true)]),
        })
    }
}

#[derive(Debug, Clone)]
pub struct WindowDescriptor {
    pub func: WindowFunc,
    pub name: &'static str,
    pub nullable: bool,
}

impl WindowDescriptor {
    pub fn resolve_return_type(
        &self,
        arg_types: &[DataType],
    ) -> exn::Result<DataType, FunctionError> {
        match self.func {
            WindowFunc::Lag | WindowFunc::Lead if (1..=3).contains(&arg_types.len()) => {
                Ok(arg_types[0].clone())
            }
            WindowFunc::FirstValue | WindowFunc::LastValue if arg_types.len() == 1 => {
                Ok(arg_types[0].clone())
            }
            WindowFunc::NthValue if matches!(arg_types, [_, DataType::Int64 | DataType::Null]) => {
                Ok(arg_types[0].clone())
            }
            WindowFunc::Lag
            | WindowFunc::Lead
            | WindowFunc::FirstValue
            | WindowFunc::LastValue
            | WindowFunc::NthValue => {
                exn::bail!(FunctionError::invalid_sql(format!(
                    "Invalid number of arguments to {}",
                    self.name
                )))
            }
            WindowFunc::Ntile => {
                let [arg] = arg_types else {
                    exn::bail!(FunctionError::invalid_sql("NTILE requires 1 argument"));
                };
                if !arg.is_integer() && *arg != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "NTILE requires an integer bucket count, got {arg}"
                    )));
                }
                Ok(DataType::Int64)
            }
            WindowFunc::PercentRank | WindowFunc::CumeDist => {
                if !arg_types.is_empty() {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{} expects 0 arguments",
                        self.name
                    )));
                }
                Ok(DataType::Float64)
            }
            WindowFunc::RowNumber | WindowFunc::Rank | WindowFunc::DenseRank => {
                if !arg_types.is_empty() {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{} expects 0 arguments",
                        self.name
                    )));
                }
                Ok(DataType::Int64)
            }
            WindowFunc::Count => {
                if arg_types.len() > 1 {
                    exn::bail!(FunctionError::invalid_sql("COUNT expects 0 or 1 argument"));
                }
                Ok(DataType::Int64)
            }
            WindowFunc::Sum => {
                let [arg] = arg_types else {
                    exn::bail!(FunctionError::invalid_sql("SUM requires 1 argument"));
                };
                match arg {
                    DataType::Decimal(_, s) => Ok(DataType::Decimal(38, *s)),
                    dt if dt.is_signed_integer() => Ok(DataType::Int64),
                    dt if dt.is_unsigned_integer() => Ok(DataType::UInt64),
                    DataType::Float32 | DataType::Float64 => Ok(DataType::Float64),
                    DataType::Null => Ok(DataType::Null),
                    other => exn::bail!(FunctionError::type_mismatch(format!(
                        "Unsupported window argument {other} for SUM"
                    ))),
                }
            }
            WindowFunc::Avg
            | WindowFunc::StddevSamp
            | WindowFunc::SkewnessSamp
            | WindowFunc::SkewnessPop
            | WindowFunc::KurtosisSamp
            | WindowFunc::KurtosisPop => {
                let [arg] = arg_types else {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{} requires 1 argument",
                        self.name
                    )));
                };
                if !arg.is_numeric() && *arg != DataType::Null {
                    exn::bail!(FunctionError::type_mismatch(format!(
                        "Unsupported window argument {arg} for {}",
                        self.name
                    )));
                }
                Ok(DataType::Float64)
            }
            WindowFunc::Min | WindowFunc::Max => {
                let [arg] = arg_types else {
                    exn::bail!(FunctionError::invalid_sql(format!(
                        "{} requires 1 argument",
                        self.name
                    )));
                };
                Ok(arg.clone())
            }
        }
    }
}
