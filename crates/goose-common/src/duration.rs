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

//! Shared human-readable duration parsing (`DurationSpec`) for configuration files,
//! environment variables, and CLI arguments.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

/// Error returned when parsing a [`DurationSpec`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DurationParseError {
    message: String,
}

impl DurationParseError {
    fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for DurationParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for DurationParseError {}

/// Human-readable duration specification supporting explicit unit suffixes
/// (`ms`, `s`, `m`, `h`, `d`) and optional default-unit bare integer parsing
/// for backward compatibility with numeric millisecond or second settings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DurationSpec(Duration);

impl DurationSpec {
    pub const fn from_duration(duration: Duration) -> Self {
        Self(duration)
    }

    pub const fn from_millis(ms: u64) -> Self {
        Self(Duration::from_millis(ms))
    }

    pub const fn from_secs(secs: u64) -> Self {
        Self(Duration::from_secs(secs))
    }

    pub const fn as_duration(self) -> Duration {
        self.0
    }

    pub const fn as_secs(self) -> u64 {
        self.0.as_secs()
    }

    /// Returns the total duration in whole milliseconds if it fits in `u64`.
    pub fn checked_millis(self) -> Option<u64> {
        u64::try_from(self.0.as_millis()).ok()
    }

    /// Returns `true` when the duration has no sub-second remainder.
    pub const fn is_whole_secs(self) -> bool {
        self.0.subsec_nanos() == 0
    }

    /// Parses a duration string requiring an explicit unit suffix (`ms`, `s`, `m`, `h`, `d`).
    pub fn parse_str(raw: &str) -> Result<Self, DurationParseError> {
        Self::parse_with_default(raw, None)
    }

    /// Parses a duration string where bare non-negative integers are interpreted as seconds.
    pub fn parse_secs(raw: &str) -> Result<Self, DurationParseError> {
        Self::parse_with_default(raw, Some(DefaultUnit::Seconds))
    }

    /// Parses a duration string where bare non-negative integers are interpreted as milliseconds.
    pub fn parse_millis(raw: &str) -> Result<Self, DurationParseError> {
        Self::parse_with_default(raw, Some(DefaultUnit::Millis))
    }

    fn parse_with_default(
        raw: &str,
        default_unit: Option<DefaultUnit>,
    ) -> Result<Self, DurationParseError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(DurationParseError::new("duration cannot be empty"));
        }
        if trimmed.starts_with('-') {
            return Err(DurationParseError::new(format!(
                "invalid duration '{raw}': negative values are not allowed"
            )));
        }
        let split = trimmed
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(trimmed.len());
        if split == 0 {
            return Err(DurationParseError::new(format!(
                "invalid duration '{raw}': expected a non-negative integer followed by ms, s, m, h, or d"
            )));
        }
        let value = trimmed[..split].parse::<u64>().map_err(|_| {
            DurationParseError::new(format!("invalid duration '{raw}': value overflows u64"))
        })?;
        let suffix = trimmed[split..].trim();
        if suffix.is_empty() {
            return match default_unit {
                Some(DefaultUnit::Millis) => Ok(Self::from_millis(value)),
                Some(DefaultUnit::Seconds) => Ok(Self::from_secs(value)),
                None => Err(DurationParseError::new(format!(
                    "invalid duration '{raw}': missing unit suffix (expected ms, s, m, h, or d)"
                ))),
            };
        }
        let unit = suffix.to_ascii_lowercase();
        let duration = match unit.as_str() {
            "ms" | "msec" | "msecs" => Duration::from_millis(value),
            "s" | "sec" | "secs" => Duration::from_secs(value),
            "m" | "min" | "mins" => {
                let secs = value.checked_mul(60).ok_or_else(|| {
                    DurationParseError::new(format!("invalid duration '{raw}': value overflows"))
                })?;
                Duration::from_secs(secs)
            }
            "h" | "hr" | "hrs" => {
                let secs = value.checked_mul(3_600).ok_or_else(|| {
                    DurationParseError::new(format!("invalid duration '{raw}': value overflows"))
                })?;
                Duration::from_secs(secs)
            }
            "d" | "day" | "days" => {
                let secs = value.checked_mul(86_400).ok_or_else(|| {
                    DurationParseError::new(format!("invalid duration '{raw}': value overflows"))
                })?;
                Duration::from_secs(secs)
            }
            _ => {
                return Err(DurationParseError::new(format!(
                    "invalid duration '{raw}': unknown unit '{suffix}' (expected ms, s, m, h, or d)"
                )));
            }
        };
        Ok(Self(duration))
    }
}

#[derive(Clone, Copy)]
enum DefaultUnit {
    Millis,
    Seconds,
}

impl From<Duration> for DurationSpec {
    fn from(duration: Duration) -> Self {
        Self(duration)
    }
}

impl From<DurationSpec> for Duration {
    fn from(spec: DurationSpec) -> Self {
        spec.0
    }
}

impl FromStr for DurationSpec {
    type Err = DurationParseError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_str(s)
    }
}

impl fmt::Display for DurationSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_zero() {
            return f.write_str("0s");
        }
        if self.0.subsec_nanos() != 0 {
            return write!(f, "{}ms", self.0.as_millis());
        }
        let secs = self.0.as_secs();
        if secs.is_multiple_of(86_400) {
            write!(f, "{}d", secs / 86_400)
        } else if secs.is_multiple_of(3_600) {
            write!(f, "{}h", secs / 3_600)
        } else if secs.is_multiple_of(60) {
            write!(f, "{}m", secs / 60)
        } else {
            write!(f, "{secs}s")
        }
    }
}
