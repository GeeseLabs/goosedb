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

use super::{BinaryOp, Expr, Fallibility, ScalarFunc, Volatility};
use crate::DataType;

/// Portable call identity. Every change to binding or invocation semantics requires a new version.
#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct FunctionId {
    pub namespace: String,
    pub name: String,
    pub version: u32,
}

impl FunctionId {
    pub fn new(namespace: impl Into<String>, name: impl Into<String>, version: u32) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            version,
        }
    }

    pub fn valid(&self) -> bool {
        self.version >= 1 && Self::valid_name(&self.namespace) && Self::valid_name(&self.name)
    }

    pub fn valid_name(name: &str) -> bool {
        name.len() <= 64
            && name.as_bytes().first().is_some_and(u8::is_ascii_alphabetic)
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
    }
}

impl std::fmt::Display for FunctionId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}.{}@{}", self.namespace, self.name, self.version)
    }
}

#[derive(
    Clone,
    Copy,
    Default,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub enum NullHandling {
    #[default]
    Strict,
    CalledOnNullInput,
}

#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct ExternalScalarRef {
    pub id: FunctionId,
    pub payload: Vec<u8>,
    pub argument_types: Vec<DataType>,
    pub return_type: DataType,
    pub volatility: Volatility,
    pub fallibility: Fallibility,
    pub nullable: bool,
    pub null_handling: NullHandling,
}

impl ExternalScalarRef {
    pub const MAX_PAYLOAD_BYTES: usize = 4096;

    pub fn primitive(ty: &DataType) -> bool {
        if let DataType::Decimal(p, s) = ty {
            return crate::decimal::decimal_type((*p).into(), (*s).into()).is_ok();
        }
        ty.is_integer()
            || matches!(
                ty,
                DataType::Float32
                    | DataType::Float64
                    | DataType::Boolean
                    | DataType::Date32
                    | DataType::TimestampMicros
                    | DataType::Utf8
                    | DataType::Binary
            )
    }

    pub fn valid_signature(types: &[DataType]) -> bool {
        types.len() <= 16 && types.iter().all(Self::primitive)
    }

    pub fn valid(&self) -> bool {
        self.id.valid()
            && Self::valid_signature(&self.argument_types)
            && Self::primitive(&self.return_type)
            && self.payload.len() <= Self::MAX_PAYLOAD_BYTES
    }

    pub fn accepts(&self, args: &[Expr]) -> bool {
        args.iter()
            .map(Expr::get_type)
            .eq(self.argument_types.iter().cloned())
    }
}

impl Expr {
    pub fn contains_external(&self) -> bool {
        self.any_expr(&mut |e| matches!(e, Self::ExternalScalar { .. }))
    }

    pub fn contains_volatile_external(&self) -> bool {
        self.any_expr(&mut |e| matches!(e, Self::ExternalScalar { udf, .. } if udf.volatility == Volatility::Volatile))
    }

    /// Evaluation of a volatile call must never depend on a row mask or TRY replay.
    pub fn conditional_volatile(&self) -> bool {
        self.any_expr(&mut |e| e.is_conditional() && e.contains_volatile_external())
    }

    pub fn is_conditional(&self) -> bool {
        matches!(
            self,
            Self::Try(_)
                | Self::Case { .. }
                | Self::BinaryExpr {
                    op: BinaryOp::And | BinaryOp::Or,
                    ..
                }
                | Self::ScalarFunction {
                    func: ScalarFunc::Coalesce,
                    ..
                }
        )
    }
}
