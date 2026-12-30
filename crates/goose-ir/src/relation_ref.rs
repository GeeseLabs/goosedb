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

//! Structured SQL relation identifier preserving segment boundaries across dotted,
//! quoted, and multi-level namespace names.

use std::fmt;

/// Structured SQL relation identifier (`[catalog, [schema...], table]`).
///
/// The canonical string representation leaves plain segments (non-empty and free of `.`
/// and `"`) unquoted so ordinary names such as `wh.default.orders` stay unchanged, while
/// double-quoting any segment containing `.` or `"` (doubling embedded `"` to `""`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RelationRef {
    parts: Vec<String>,
}

impl RelationRef {
    /// Builds a [`RelationRef`] from ordered identifier segments.
    pub fn from_parts<I, S>(parts: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            parts: parts.into_iter().map(Into::into).collect(),
        }
    }

    /// Returns the identifier segments in order.
    pub fn parts(&self) -> &[String] {
        &self.parts
    }

    /// Consumes the reference and returns its ordered identifier segments.
    pub fn into_parts(self) -> Vec<String> {
        self.parts
    }

    /// Returns the number of segments in the identifier.
    pub fn len(&self) -> usize {
        self.parts.len()
    }

    /// Returns `true` if the identifier has no segments.
    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    /// Formats ordered identifier segments into the lossless canonical string form.
    ///
    /// Plain segments (non-empty, containing neither `.` nor `"`) are written verbatim;
    /// segments containing `.` or `"` (or empty segments) are wrapped in double quotes
    /// with embedded `"` escaped as `""`.
    pub fn format_parts<'a, I>(parts: I) -> String
    where
        I: IntoIterator<Item = &'a str>,
    {
        let mut out = String::new();
        for (idx, part) in parts.into_iter().enumerate() {
            if idx > 0 {
                out.push('.');
            }
            write_canonical_segment(&mut out, part);
        }
        out
    }

    /// Parses a canonical (or plain dot-separated) relation identifier into its segments.
    ///
    /// Returns `None` for empty strings, filesystem/URI paths containing `/`, `\`, `:`,
    /// or `\0`, trailing/leading/empty unquoted dots, or malformed double-quoted segments.
    pub fn parse(raw: &str) -> Option<Self> {
        if raw.is_empty() || raw.contains(['/', '\\', ':', '\0']) {
            return None;
        }
        let bytes = raw.as_bytes();
        let len = bytes.len();
        let mut pos = 0usize;
        let mut parts = Vec::new();
        loop {
            if pos >= len {
                return None;
            }
            if bytes[pos] == b'"' {
                pos += 1;
                let mut seg = String::new();
                let mut closed = false;
                while pos < len {
                    if bytes[pos] == b'"' {
                        if pos + 1 < len && bytes[pos + 1] == b'"' {
                            seg.push('"');
                            pos += 2;
                        } else {
                            pos += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = raw[pos..].chars().next()?;
                        seg.push(ch);
                        pos += ch.len_utf8();
                    }
                }
                if !closed {
                    return None;
                }
                parts.push(seg);
                if pos == len {
                    break;
                }
                if bytes[pos] != b'.' {
                    return None;
                }
                pos += 1;
                if pos == len {
                    return None;
                }
            } else {
                let start = pos;
                while pos < len && bytes[pos] != b'.' {
                    if bytes[pos] == b'"' {
                        return None;
                    }
                    pos += 1;
                }
                if pos == start {
                    return None;
                }
                parts.push(raw[start..pos].to_owned());
                if pos == len {
                    break;
                }
                pos += 1;
                if pos == len {
                    return None;
                }
            }
        }
        (!parts.is_empty()).then_some(Self { parts })
    }
}

fn write_canonical_segment(out: &mut String, part: &str) {
    if part.is_empty() || part.contains(['.', '"']) {
        out.push('"');
        for ch in part.chars() {
            if ch == '"' {
                out.push('"');
            }
            out.push(ch);
        }
        out.push('"');
    } else {
        out.push_str(part);
    }
}

impl fmt::Display for RelationRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = String::new();
        for (idx, part) in self.parts.iter().enumerate() {
            if idx > 0 {
                out.push('.');
            }
            write_canonical_segment(&mut out, part);
        }
        f.write_str(&out)
    }
}
