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

//! Validate the representation offsets in HTTP partial responses.

use http::HeaderMap;

use crate::IoError;

#[derive(Clone, Copy)]
pub(crate) struct RangeReply {
    first: u64,
    end: u64,
    pub(crate) total: Option<u64>,
}
impl RangeReply {
    pub(crate) fn parse(headers: &HeaderMap) -> exn::Result<Self, IoError> {
        let invalid = || IoError::transport("Missing or invalid HTTP Content-Range");
        let mut fields = headers.get_all(http::header::CONTENT_RANGE).iter();
        let (unit, value) = fields
            .next()
            .and_then(|h| h.to_str().ok())
            .and_then(|v| v.split_once(' '))
            .ok_or_else(invalid)?;
        if fields.next().is_some() || !unit.eq_ignore_ascii_case("bytes") {
            exn::bail!(invalid());
        }
        let (range, size) = value.split_once('/').ok_or_else(invalid)?;
        let (first, last) = range.split_once('-').ok_or_else(invalid)?;
        let number = |s: &str| {
            s.bytes()
                .all(|c| c.is_ascii_digit())
                .then(|| s.parse::<u64>().ok())
                .flatten()
        };
        let first = number(first).ok_or_else(invalid)?;
        let end = number(last)
            .and_then(|n| n.checked_add(1))
            .ok_or_else(invalid)?;
        let total = if size == "*" {
            None
        } else {
            Some(number(size).ok_or_else(invalid)?)
        };
        if end <= first || total.is_some_and(|n| end > n) {
            exn::bail!(invalid());
        }
        if let Some(len) = headers.get(http::header::CONTENT_LENGTH)
            && len.to_str().ok().and_then(number) != Some(end - first)
        {
            exn::bail!(IoError::transport("HTTP range and Content-Length disagree"));
        }
        Ok(Self { first, end, total })
    }
    pub(crate) fn require_span(self, start: u64, end: u64) -> exn::Result<(), IoError> {
        if self.first != start || self.end != end {
            exn::bail!(IoError::transport(
                "HTTP Content-Range does not match requested bytes"
            ));
        }
        Ok(())
    }
    pub(crate) fn require_from(self, start: u64) -> exn::Result<(), IoError> {
        if self.first != start || self.total.is_some_and(|n| self.end != n) {
            exn::bail!(IoError::transport(
                "HTTP Content-Range does not match open-ended request"
            ));
        }
        Ok(())
    }
}
