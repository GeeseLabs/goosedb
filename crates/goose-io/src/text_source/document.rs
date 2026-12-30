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

use std::io::BufRead;

use bytes::Buf;

use crate::IoError;
use crate::text_source::jsonl::line_len;
use crate::text_stream::text_read_error;

pub(crate) fn detect(sample: &[u8]) -> bool {
    let sample = sample.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(sample);
    let sample = sample.trim_ascii_start();
    if sample.starts_with(b"[") {
        return true;
    }
    if !sample.starts_with(b"{") {
        return false;
    }
    let line = &sample[..line_len(sample)];
    let mut stream =
        serde_json::Deserializer::from_slice(line).into_iter::<serde::de::IgnoredAny>();
    match stream.next() {
        Some(Ok(_)) => line[stream.byte_offset()..]
            .trim_ascii_start()
            .starts_with(b"{"),
        Some(Err(error)) => error.is_eof(),
        None => false,
    }
}

/// The ordinary newline-delimited layout needs only a delimiter search. Ambiguous
/// boundaries (including a line ending at a nested closing brace) use the parser.
fn sequence_len(bytes: &[u8], more: bool, adjacent_objects: bool) -> Option<usize> {
    let n = line_len(bytes);
    let (line, tail) = bytes.split_at(n);
    if more && !line.ends_with(b"\n") {
        return None;
    }
    let trimmed = line.trim_ascii();
    if !trimmed.starts_with(b"{")
        || (!adjacent_objects
            && trimmed.ends_with(b"}")
            && tail.trim_ascii_start().starts_with(b"{"))
    {
        return Some(n);
    }
    let mut stream =
        serde_json::Deserializer::from_slice(bytes).into_iter::<serde::de::IgnoredAny>();
    match stream.next() {
        Some(Ok(_)) => {
            let end = stream.byte_offset();
            let suffix = &bytes[end..];
            let trailing = &suffix[..line_len(suffix)];
            if trailing.trim_ascii_start().starts_with(b"{") {
                return Some(end);
            }
            if more && !trailing.ends_with(b"\n") {
                return None;
            }
            Some(end + trailing.len())
        }
        Some(Err(error)) if error.is_eof() && more => None,
        // Return the malformed physical line to the row decoder; subsequent valid
        // lines still receive their own attempt under ignore_errors.
        _ => Some(n),
    }
}

pub(crate) fn sequence(mut bytes: &[u8], truncated: bool) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        if bytes.is_empty() {
            return None;
        }
        let n = sequence_len(bytes, truncated, false)?;
        let (record, rest) = bytes.split_at(n);
        bytes = rest;
        Some(record.strip_suffix(b"\n").unwrap_or(record))
    })
}

#[derive(Clone, Copy)]
enum State {
    Start,
    Sequence,
    ArrayStart,
    ArrayNext,
    Done,
}

/// Frames one object at a time from a top-level array or sequence. Object syntax,
/// field conversion and projection are shared with the newline-delimited reader.
pub(crate) struct DocumentRecords<R> {
    reader: R,
    state: State,
    pending: bytes::BytesMut,
    eof: bool,
    adjacent_objects: bool,
}

impl<R: BufRead> DocumentRecords<R> {
    pub(crate) fn new(reader: R, adjacent_objects: bool) -> Self {
        Self {
            reader,
            state: State::Start,
            pending: Default::default(),
            eof: false,
            adjacent_objects,
        }
    }

    fn peek_nonspace(&mut self) -> exn::Result<Option<u8>, IoError> {
        loop {
            let buf = self.reader.fill_buf().map_err(text_read_error)?;
            if buf.is_empty() {
                return Ok(None);
            }
            let n = buf
                .iter()
                .position(|b| !b.is_ascii_whitespace())
                .unwrap_or(buf.len());
            let first = buf.get(n).copied();
            self.reader.consume(n);
            if first.is_some() {
                return Ok(first);
            }
        }
    }

    fn next_sequence(
        &mut self,
        out: &mut Vec<u8>,
        limit: usize,
        truncated: bool,
    ) -> exn::Result<bool, IoError> {
        loop {
            if !self.pending.is_empty()
                && let Some(n) =
                    sequence_len(&self.pending, !self.eof || truncated, self.adjacent_objects)
            {
                if n > limit {
                    exn::bail!(IoError::new(
                        goose_ir::ErrorCode::MemoryLimitExceeded,
                        format!("JSON object exceeds the {limit}-byte scan window")
                    ));
                }
                if self.pending[..n].trim_ascii().is_empty() {
                    self.pending.advance(n);
                    continue;
                }
                out.extend_from_slice(&self.pending[..n]);
                self.pending.advance(n);
                return Ok(true);
            }
            if self.eof {
                return Ok(false);
            }
            // Double the lookahead for ambiguous (usually multiline) records so
            // repeated parser attempts inspect a linear number of bytes overall.
            let target = self
                .pending
                .len()
                .saturating_mul(2)
                .max(8192)
                .min(limit.saturating_add(1));
            if self.pending.len() >= target {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::MemoryLimitExceeded,
                    format!("JSON object exceeds the {limit}-byte scan window")
                ));
            }
            while self.pending.len() < target {
                let chunk = self.reader.fill_buf().map_err(text_read_error)?;
                if chunk.is_empty() {
                    self.eof = true;
                    break;
                }
                let n = chunk.len().min(target - self.pending.len());
                self.pending.extend_from_slice(&chunk[..n]);
                self.reader.consume(n);
            }
        }
    }

    pub(crate) fn next(
        &mut self,
        out: &mut Vec<u8>,
        limit: usize,
        truncated: bool,
    ) -> exn::Result<bool, IoError> {
        out.clear();
        if matches!(self.state, State::Sequence) {
            return self.next_sequence(out, limit, truncated);
        }
        let mut first = self.peek_nonspace()?;
        if matches!(self.state, State::Start) {
            if first == Some(b'[') {
                self.reader.consume(1);
                self.state = State::ArrayStart;
                first = self.peek_nonspace()?;
            } else {
                self.state = State::Sequence;
                return self.next_sequence(out, limit, truncated);
            }
        }
        if matches!(self.state, State::ArrayNext | State::ArrayStart) && first == Some(b']') {
            self.reader.consume(1);
            self.state = State::Done;
            first = self.peek_nonspace()?;
        }
        if matches!(self.state, State::Done) {
            if first.is_some() {
                exn::bail!(IoError::data_corruption("Unexpected data after JSON array"));
            }
            return Ok(false);
        }
        if first.is_none() && truncated {
            return Ok(false);
        }
        if matches!(self.state, State::ArrayNext) {
            if first != Some(b',') {
                exn::bail!(IoError::data_corruption(
                    "Expected a comma or closing JSON array bracket"
                ));
            }
            self.reader.consume(1);
            first = self.peek_nonspace()?;
        }
        if first.is_none() && truncated {
            return Ok(false);
        }
        if first != Some(b'{') {
            exn::bail!(IoError::data_corruption("Expected an object in JSON input"));
        }
        let mut depth = 0usize;
        let mut string = false;
        let mut escape = false;
        loop {
            let buf = self.reader.fill_buf().map_err(text_read_error)?;
            if buf.is_empty() {
                if truncated {
                    return Ok(false);
                }
                exn::bail!(IoError::data_corruption("Unterminated JSON object"));
            }
            let end = buf.iter().position(|&byte| {
                if escape {
                    escape = false;
                    return false;
                }
                if string && byte == b'\\' {
                    escape = true;
                    return false;
                }
                if byte == b'"' {
                    string = !string;
                    return false;
                }
                if string {
                    return false;
                }
                match byte {
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => depth -= 1,
                    _ => {}
                }
                depth == 0
            });
            let n = end.map_or(buf.len(), |i| i + 1);
            if out.len().saturating_add(n) > limit {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::MemoryLimitExceeded,
                    format!("JSON object exceeds the {limit}-byte scan window")
                ));
            }
            out.extend_from_slice(&buf[..n]);
            self.reader.consume(n);
            if end.is_some() {
                if matches!(self.state, State::ArrayStart) {
                    self.state = State::ArrayNext;
                }
                return Ok(true);
            }
        }
    }
}
