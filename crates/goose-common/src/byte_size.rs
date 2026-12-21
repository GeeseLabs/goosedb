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

//! Human-readable byte-size parsing (`BSize64`-compatible) for SQL write and maintenance options.

use std::fmt;

/// Error returned when parsing a byte size string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ByteSizeParseError {
    message: String,
}

impl ByteSizeParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for ByteSizeParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for ByteSizeParseError {}

/// Parses a non-negative byte size supporting raw byte integers and SI (`K`/`KB`, `M`/`MB`,
/// `G`/`GB`, `T`/`TB`, `P`/`PB`, `E`/`EB`) or IEC (`Ki`/`KiB`, `Mi`/`MiB`, `Gi`/`GiB`,
/// `Ti`/`TiB`, `Pi`/`PiB`, `Ei`/`EiB`) suffixes.
pub fn parse_byte_size(raw: &str) -> Result<u64, ByteSizeParseError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ByteSizeParseError::new("byte size cannot be empty"));
    }
    if trimmed.starts_with('-') {
        return Err(ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': negative values are not allowed"
        )));
    }
    let split = trimmed
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(trimmed.len());
    if split == 0 {
        return Err(ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': expected a non-negative number with optional size suffix"
        )));
    }
    let num_str = &trimmed[..split];
    let suffix = trimmed[split..].trim();
    let unit: u128 = match suffix.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" => 1_000,
        "m" | "mb" => 1_000_000,
        "g" | "gb" => 1_000_000_000,
        "t" | "tb" => 1_000_000_000_000,
        "p" | "pb" => 1_000_000_000_000_000,
        "e" | "eb" => 1_000_000_000_000_000_000,
        "ki" | "kib" => 1u128 << 10,
        "mi" | "mib" => 1u128 << 20,
        "gi" | "gib" => 1u128 << 30,
        "ti" | "tib" => 1u128 << 40,
        "pi" | "pib" => 1u128 << 50,
        "ei" | "eib" => 1u128 << 60,
        _ => {
            return Err(ByteSizeParseError::new(format!(
                "invalid byte size '{raw}': unrecognized unit '{suffix}'"
            )));
        }
    };

    if !num_str.contains('.') {
        let count: u128 = num_str.parse().map_err(|_| {
            ByteSizeParseError::new(format!("invalid byte size '{raw}': value overflows u64"))
        })?;
        let bytes = count.checked_mul(unit).ok_or_else(|| {
            ByteSizeParseError::new(format!("invalid byte size '{raw}': value overflows u64"))
        })?;
        return u64::try_from(bytes).map_err(|_| {
            ByteSizeParseError::new(format!("invalid byte size '{raw}': value overflows u64"))
        });
    }

    let (whole_str, frac_str) = num_str
        .split_once('.')
        .expect("checked decimal point above");
    if frac_str.contains('.') || (whole_str.is_empty() && frac_str.is_empty()) {
        return Err(ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': malformed decimal number"
        )));
    }
    let val: f64 = num_str.parse().map_err(|_| {
        ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': malformed decimal number"
        ))
    })?;
    if !val.is_finite() || val < 0.0 {
        return Err(ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': must be finite and >= 0"
        )));
    }
    let scaled = (val * (unit as f64)).round();
    if !scaled.is_finite() || scaled < 0.0 || scaled > (u64::MAX as f64) {
        return Err(ByteSizeParseError::new(format!(
            "invalid byte size '{raw}': value overflows u64"
        )));
    }
    Ok(scaled as u64)
}
