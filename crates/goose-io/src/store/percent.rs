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

//! Percent-decoding (`%XX`) for URI paths, query values, and Hive partition values.
//!
//! The lossy functions accept any input: a `%` that does not start two hexadecimal digits stays
//! as written, and bytes that do not form UTF-8 become U+FFFD. [`decode_strict`] instead rejects
//! malformed escapes, caller-chosen escaped bytes, and non-UTF-8 output.

use std::fmt;

/// Why [`decode_strict`] rejected its input.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PercentDecodeError {
    /// A `%` is not followed by two hexadecimal digits.
    InvalidEscape,
    /// An escape decodes to a byte the caller rejects.
    RejectedByte(u8),
    /// The decoded bytes are not UTF-8.
    InvalidUtf8,
}

impl fmt::Display for PercentDecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEscape => f.write_str("invalid percent escape"),
            Self::RejectedByte(byte) => write!(f, "percent escape %{byte:02X} is not allowed"),
            Self::InvalidUtf8 => f.write_str("percent-decoded bytes are not UTF-8"),
        }
    }
}

impl std::error::Error for PercentDecodeError {}

/// Decodes a URI path or Hive partition value. `+` stays a literal plus.
pub fn decode_lossy(raw: &str) -> String {
    String::from_utf8_lossy(&lossy_bytes(raw, false)).into_owned()
}

/// Decodes percent escapes into raw bytes without replacing invalid UTF-8 sequences. `+` stays a
/// literal plus.
pub fn decode_bytes_lossy(raw: &str) -> Vec<u8> {
    lossy_bytes(raw, false)
}

/// Decodes a form-encoded query component, where `+` encodes a space.
pub fn decode_query_lossy(raw: &str) -> String {
    String::from_utf8_lossy(&lossy_bytes(raw, true)).into_owned()
}

/// Decodes `raw`, rejecting a `%` without two hexadecimal digits, any escape that decodes to a
/// byte in `rejected`, and output that is not UTF-8. `+` stays a literal plus. Errors are
/// reported in input order, so the first offending escape determines the error.
pub fn decode_strict(raw: &str, rejected: &[u8]) -> Result<String, PercentDecodeError> {
    let mut bytes = raw.bytes();
    let mut out = Vec::with_capacity(raw.len());
    while let Some(byte) = bytes.next() {
        if byte != b'%' {
            out.push(byte);
            continue;
        }
        let hi = bytes.next().and_then(hex_value);
        let lo = bytes.next().and_then(hex_value);
        let (Some(hi), Some(lo)) = (hi, lo) else {
            return Err(PercentDecodeError::InvalidEscape);
        };
        let decoded = (hi << 4) | lo;
        if rejected.contains(&decoded) {
            return Err(PercentDecodeError::RejectedByte(decoded));
        }
        out.push(decoded);
    }
    String::from_utf8(out).map_err(|_| PercentDecodeError::InvalidUtf8)
}

fn lossy_bytes(raw: &str, plus_as_space: bool) -> Vec<u8> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while let Some(&byte) = bytes.get(index) {
        let escaped = match bytes.get(index..index + 3) {
            Some([b'%', hi, lo]) => hex_value(*hi).zip(hex_value(*lo)),
            _ => None,
        };
        if let Some((hi, lo)) = escaped {
            out.push((hi << 4) | lo);
            index += 3;
            continue;
        }
        out.push(if plus_as_space && byte == b'+' {
            b' '
        } else {
            byte
        });
        index += 1;
    }
    out
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
