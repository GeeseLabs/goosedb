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

pub use goose_common::SourceSpan;

/// Stable diagnostic categories within the existing SQL error classes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeDiagnostic {
    NoCommonType,
    ExplicitCastRequired,
    VariantExtractionRequired,
    LossyCastRequired,
    InvalidLiteral,
    DecimalPrecisionRequired,
    NoMatchingSignature,
    AmbiguousSignature,
    CommonPrecisionOverflow,
}

impl TypeDiagnostic {
    pub fn id(self) -> &'static str {
        match self {
            Self::NoCommonType => "T0101",
            Self::ExplicitCastRequired => "T0102",
            Self::VariantExtractionRequired => "T0104",
            Self::LossyCastRequired => "T0105",
            Self::InvalidLiteral => "T0103",
            Self::DecimalPrecisionRequired => "T0107",
            Self::NoMatchingSignature => "T0201",
            Self::AmbiguousSignature => "T0202",
            Self::CommonPrecisionOverflow => "T0203",
        }
    }
}
