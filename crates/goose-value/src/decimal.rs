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

//! Fixed-point SQL arithmetic. A coefficient is signed and its scale is nonnegative.
use goose_common::IrError;
use goose_types::decimal::checked_coefficient;
use goose_types::decimal::parse_coefficient;

use crate::ScalarValue;

pub fn checked(value: i128, p: u8, s: i8) -> Result<ScalarValue, IrError> {
    checked_coefficient(value, p, s).map(|v| ScalarValue::Decimal128(v, p, s))
}

pub fn parse(text: &str, p: u8, s: i8) -> Result<ScalarValue, IrError> {
    parse_coefficient(text, p, s).map(|v| ScalarValue::Decimal128(v, p, s))
}

pub(crate) fn float(value: f64, p: u8, s: i8) -> Result<ScalarValue, IrError> {
    goose_types::decimal::from_f64(value, p, s).map(|v| ScalarValue::Decimal128(v, p, s))
}

pub fn coefficient(v: &ScalarValue) -> Option<(i128, i8)> {
    match v {
        ScalarValue::Decimal128(c, _, s) => Some((*c, *s)),
        other => other.as_integer().map(|value| (value, 0)),
    }
}
