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

use std::io::Read;
use std::ops::ControlFlow;
use std::path::Path;
use std::sync::Arc;

use goose_ir::Schema;

use crate::IoError;
use crate::local_io::AdmittedFile;
use crate::object_store::JoinAllResults;
use crate::object_store::ObjectStore;
use crate::object_store::admitted_range_async;
use crate::object_store::before_deadline;
use crate::object_store::io_deadline;
use crate::object_store::spawn_blocking_io;
use crate::opendal_store::is_remote_uri;
use crate::text_source::TextScanOptions;
use crate::text_stream::MAX_TEXT_RECORD_BYTES;

/// Streaming O(1)-memory state machine that computes quote-safe, record-aligned `(start, end)`
/// byte stripes for an RFC 4180 CSV/TSV stream, skipping an optional UTF-8 BOM and the header row
/// without buffering the entire file in RAM.
pub struct CsvStripeScanner {
    stripe_bytes: u64,
    offset: u64,
    bom_buf: [u8; 3],
    bom_len: usize,
    quote: u8,
    escape: u8,
    pending_escape: bool,
    delimiter: u8,
    field_start: bool,
    bom_resolved: bool,
    skip_records: usize,
    in_quotes: bool,
    pending_quote: bool,
    pending_cr: bool,
    quoted_cr: bool,
    line: usize,
    stripe_start_line: usize,
    stripe_start: u64,
    record_start: u64,
    oversized_record: bool,
    record_window: Option<u64>,
    stripes: Vec<(u64, u64)>,
    stripe_lines: Vec<usize>,
}

pub(crate) fn count_newlines(bytes: &[u8], prev_cr: &mut bool) -> usize {
    let mut count = 0usize;
    for &b in bytes {
        if *prev_cr {
            *prev_cr = false;
            if b == b'\n' {
                continue;
            }
        }
        if b == b'\r' {
            count += 1;
            *prev_cr = true;
        } else if b == b'\n' {
            count += 1;
        }
    }
    count
}

pub(crate) struct PlainChunk {
    pub(crate) first_end: Option<usize>,
    complete: Option<usize>,
    newlines: usize,
}

impl PlainChunk {
    pub(crate) fn inspect(bytes: &[u8], quote: u8) -> Option<Self> {
        if bytes.is_empty() || bytes.contains(&quote) {
            return None;
        }
        let complete = bytes
            .strip_suffix(b"\r")
            .unwrap_or(bytes)
            .iter()
            .rposition(|&b| b == b'\n' || b == b'\r')
            .map(|p| p + 1);
        // Before this newline a preceding block may own part of the same record.
        let first_end = bytes
            .iter()
            .position(|&b| matches!(b, b'\r' | b'\n'))
            .map(|i| i + 1 + usize::from(bytes[i] == b'\r' && bytes.get(i + 1) == Some(&b'\n')));
        let mut prev_cr = false;
        let newlines = count_newlines(bytes, &mut prev_cr);
        Some(Self {
            complete,
            first_end,
            newlines,
        })
    }
}

/// The incoming quote state depends on preceding ranges. Compute both
/// transitions independently of their completion order, without keeping
/// per-record offsets or duplicating the input buffer.
pub(crate) enum CsvProbe {
    Plain(PlainChunk),
    Quoted(Box<[CsvStripeScanner; 2]>),
}

impl CsvProbe {
    pub(crate) fn inspect(
        bytes: &[u8],
        delimiter: u8,
        options: &TextScanOptions,
        remote: bool,
    ) -> Option<Self> {
        if let Some(plain) = PlainChunk::inspect(bytes, options.quote) {
            return Some(Self::Plain(plain));
        }
        if !remote || bytes.len() < 4096 {
            return None;
        }
        let transition = |inside| {
            let mut scan = CsvStripeScanner::new(u64::MAX, delimiter, options, 0);
            scan.bom_resolved = true;
            scan.in_quotes = inside;
            scan.field_start = !inside;
            scan.feed_bytes(bytes);
            scan
        };
        Some(Self::Quoted(Box::new([
            transition(false),
            transition(true),
        ])))
    }
}

impl CsvStripeScanner {
    pub fn new(
        stripe_bytes: u64,
        delimiter: u8,
        options: &TextScanOptions,
        skip_records: usize,
    ) -> Self {
        Self {
            stripe_bytes: stripe_bytes.max(1),
            offset: 0,
            bom_buf: [0u8; 3],
            bom_len: 0,
            bom_resolved: false,
            skip_records,
            quote: options.quote,
            escape: options.escape.unwrap_or(options.quote),
            pending_escape: false,
            delimiter,
            field_start: true,
            in_quotes: false,
            pending_quote: false,
            pending_cr: false,
            quoted_cr: false,
            line: 1,
            stripe_start_line: 1,
            stripe_start: 0,
            record_start: 0,
            oversized_record: false,
            record_window: None,
            stripes: Vec::new(),
            stripe_lines: Vec::new(),
        }
    }

    pub fn set_record_window(&mut self, bytes: usize) {
        self.record_window = Some(bytes.clamp(1, MAX_TEXT_RECORD_BYTES) as u64);
    }

    fn record_limit(&self) -> u64 {
        self.record_window.unwrap_or(MAX_TEXT_RECORD_BYTES as u64)
    }

    fn record_error(&self) -> IoError {
        if let Some(limit) = self.record_window {
            IoError::new(
                goose_ir::ErrorCode::MemoryLimitExceeded,
                format!("CSV record exceeds the {limit}-byte scan window"),
            )
        } else {
            IoError::data_corruption("CSV record exceeds the size limit")
        }
    }

    pub fn feed(&mut self, mut chunk: &[u8]) {
        if chunk.is_empty() {
            return;
        }
        if !self.bom_resolved {
            let need = 3 - self.bom_len;
            let take = need.min(chunk.len());
            self.bom_buf[self.bom_len..self.bom_len + take].copy_from_slice(&chunk[..take]);
            self.bom_len += take;
            chunk = &chunk[take..];
            if self.bom_len < 3 {
                return;
            }
            self.bom_resolved = true;
            if self.bom_buf == [0xEF, 0xBB, 0xBF] {
                self.offset = 3;
                self.stripe_start = 3;
                self.record_start = 3;
            } else {
                let prefix = self.bom_buf;
                self.feed_bytes(&prefix);
            }
        }
        self.feed_bytes(chunk);
    }

    pub fn feed_checked(&mut self, chunk: &[u8]) -> exn::Result<(), IoError> {
        self.feed(chunk);
        if self.oversized_record || self.offset - self.record_start > self.record_limit() + 1 {
            exn::bail!(self.record_error());
        }
        Ok(())
    }

    fn can_apply(&self, bytes: &[u8]) -> bool {
        self.bom_resolved
            && self.skip_records == 0
            && !self.pending_cr
            && !self.quoted_cr
            && !self.pending_quote
            && !self.pending_escape
            && self.offset - self.stripe_start + (bytes.len() as u64) < self.stripe_bytes
            && self.offset - self.record_start + (bytes.len() as u64) <= self.record_limit()
    }

    /// Resolve in byte order. When a block straddles the header, a stripe
    /// cut, a pending escape or a record size limit, replay its exact bytes.
    pub(crate) fn feed_probe(
        &mut self,
        bytes: &[u8],
        probe: Option<CsvProbe>,
    ) -> exn::Result<Option<usize>, IoError> {
        match probe {
            Some(CsvProbe::Plain(plain)) if self.feed_plain(bytes, &plain) => Ok(plain.first_end),
            Some(CsvProbe::Quoted(states))
                if self.can_apply(bytes)
                    && (self.in_quotes
                        || self.field_start
                        || bytes.first() != Some(&self.quote)) =>
            {
                let next = &states[usize::from(self.in_quotes)];
                if next.record_start != 0 {
                    self.record_start = self.offset + next.record_start;
                }
                self.offset += next.offset;
                self.line += next.line.saturating_sub(1);
                self.quoted_cr = next.quoted_cr;
                self.field_start = next.field_start;
                self.in_quotes = next.in_quotes;
                self.pending_cr = next.pending_cr;
                self.pending_quote = next.pending_quote;
                self.pending_escape = next.pending_escape;
                Ok(None)
            }
            _ => {
                self.feed_checked(bytes)?;
                Ok(None)
            }
        }
    }

    fn feed_plain(&mut self, bytes: &[u8], summary: &PlainChunk) -> bool {
        if self.in_quotes || !self.can_apply(bytes) {
            return false;
        }
        if let Some(end) = summary.complete {
            self.record_start = self.offset + end as u64;
        }
        self.offset += bytes.len() as u64;
        self.line += summary.newlines;
        self.pending_cr = bytes.last() == Some(&b'\r');
        self.field_start = bytes
            .last()
            .is_some_and(|&b| b == self.delimiter || b == b'\n' || b == b'\r');
        true
    }

    fn feed_bytes(&mut self, bytes: &[u8]) {
        if self.stripe_bytes == u64::MAX
            && !self.in_quotes
            && let Some(summary) = PlainChunk::inspect(bytes, self.quote)
            && self.feed_plain(bytes, &summary)
        {
            return;
        }
        let record_limit_with_terminator =
            self.record_limit() + u64::from(self.record_window.is_none());
        let mut bytes = bytes;
        while !bytes.is_empty() {
            if self.pending_cr {
                self.pending_cr = false;
                if bytes[0] == b'\n' {
                    self.offset += 1;
                    bytes = &bytes[1..];
                }
                self.end_record();
                continue;
            }
            if self.pending_escape {
                self.pending_escape = false;
                if bytes[0] == self.quote || bytes[0] == self.escape {
                    self.line += count_newlines(&bytes[..1], &mut self.quoted_cr);
                    bytes = &bytes[1..];
                    self.offset += 1;
                    continue;
                }
            }
            if !self.pending_quote {
                let needles = if self.in_quotes {
                    [self.quote, self.escape, self.quote]
                } else {
                    [self.quote, b'\r', b'\n']
                };
                let skip = visit_separators(bytes, needles, ControlFlow::Break)
                    .break_value()
                    .unwrap_or(bytes.len());
                if skip > 0 {
                    if self.in_quotes {
                        self.line += count_newlines(&bytes[..skip], &mut self.quoted_cr);
                    } else {
                        self.field_start =
                            bytes[skip - 1] == self.delimiter || bytes[skip - 1] == b'\r';
                    }
                    self.offset += skip as u64;
                    self.oversized_record |=
                        self.offset - self.record_start > record_limit_with_terminator;
                    bytes = &bytes[skip..];
                    if bytes.is_empty() {
                        break;
                    }
                }
            }
            let b = bytes[0];
            bytes = &bytes[1..];
            self.offset += 1;
            self.oversized_record |= self.offset - self.record_start > record_limit_with_terminator;

            if self.pending_quote {
                self.pending_quote = false;
                if self.escape == self.quote && b == self.quote {
                    // Escaped `""` inside a quoted field; stay inside quotes.
                    self.quoted_cr = false;
                    continue;
                }
                // Closing quote completed; fall through to process `b` outside quotes.
                self.in_quotes = false;
                self.quoted_cr = false;
            }

            if self.in_quotes {
                if b == self.quote {
                    self.pending_quote = true;
                } else if b == self.escape {
                    self.quoted_cr = false;
                    self.pending_escape = true;
                } else {
                    self.line += count_newlines(&[b], &mut self.quoted_cr);
                }
            } else if self.field_start && b == self.quote {
                self.field_start = false;
                self.in_quotes = true;
                self.quoted_cr = false;
            } else if b == b'\r' {
                self.line += 1;
                self.pending_cr = true;
            } else if b == b'\n' {
                self.line += 1;
                self.end_record();
            } else {
                self.field_start = b == self.delimiter || b == b'\r';
            }
        }
    }

    fn end_record(&mut self) {
        self.field_start = true;
        self.record_start = self.offset;
        if self.skip_records > 0 {
            self.skip_records -= 1;
            self.stripe_start = self.offset;
            self.stripe_start_line = self.line;
        } else if self.offset.saturating_sub(self.stripe_start) >= self.stripe_bytes {
            self.stripes.push((self.stripe_start, self.offset));
            self.stripe_lines.push(self.stripe_start_line);
            self.stripe_start = self.offset;
            self.stripe_start_line = self.line;
        }
    }

    /// Claims all completed, unskipped records after feeding a bounded scan window.
    pub fn take_complete_records(&mut self) -> (u64, u64) {
        let start = self.stripe_start;
        self.stripe_start = self.record_start.max(start);
        (start, self.stripe_start)
    }

    pub fn finish_checked(self) -> exn::Result<(u64, Vec<(u64, u64)>), IoError> {
        let scan = self.finish_checked_with_lines()?;
        Ok((scan.total_len, scan.ranges))
    }

    pub(crate) fn finish_checked_with_lines(mut self) -> exn::Result<CsvStripeScan, IoError> {
        if !self.bom_resolved && self.bom_len > 0 {
            self.bom_resolved = true;
            let mut tmp = [0u8; 3];
            let n = self.bom_len;
            tmp[..n].copy_from_slice(&self.bom_buf[..n]);
            self.feed_bytes(&tmp[..n]);
        }
        if self.oversized_record || self.offset - self.record_start > self.record_limit() {
            exn::bail!(self.record_error());
        }
        if self.pending_cr {
            self.end_record();
        }
        let total_len = self.offset;
        if self.skip_records == 0 && self.stripe_start < total_len {
            self.stripes.push((self.stripe_start, total_len));
            self.stripe_lines.push(self.stripe_start_line);
        }
        Ok(CsvStripeScan {
            total_len,
            ranges: self.stripes,
            start_lines: self.stripe_lines,
        })
    }
}

pub(crate) struct CsvStripeScan {
    pub(crate) total_len: u64,
    pub(crate) ranges: Vec<(u64, u64)>,
    pub(crate) start_lines: Vec<usize>,
}

/// Computes quote-safe, record-aligned `(start, end)` byte stripes and their 1-based starting
/// line numbers for a local or remote CSV/TSV file by streaming bounded chunks (`chunk_bytes`)
/// in O(1) memory.
pub(crate) fn compute_quote_safe_csv_stripes_streaming(
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    stripe_bytes: u64,
    chunk_bytes: usize,
    delimiter: u8,
    options: &TextScanOptions,
    skip_records: usize,
) -> exn::Result<CsvStripeScan, IoError> {
    let chunk_sz = chunk_bytes.max(1);
    let mut scanner = CsvStripeScanner::new(stripe_bytes, delimiter, options, skip_records);
    if let Some(st) = store.filter(|_| is_remote_uri(key)) {
        let file_len = crate::object_store::admitted_file_len(st, key)?;
        let mut cursor = 0u64;
        let options = Arc::new(options.clone());
        while cursor < file_len {
            let store = st.clone();
            let key = key.to_owned();
            let options = options.clone();
            // Bound in-flight payloads independently of the file size. The
            // shared storage admission limit still applies to every read.
            let probes = crate::run_io(before_deadline(io_deadline(), async move {
                let mut reads: Vec<crate::BoxFuture<'_, exn::Result<_, IoError>>> = Vec::new();
                let mut start = cursor;
                while start < file_len && reads.len() < 4 {
                    let len = (file_len - start).min(chunk_sz as u64) as usize;
                    let store = store.as_ref();
                    let key = key.as_str();
                    let options = options.clone();
                    reads.push(Box::pin(async move {
                        let bytes = admitted_range_async(store, key, start, len).await?;
                        if bytes.len() != len {
                            exn::bail!(IoError::data_corruption("Incomplete CSV range"));
                        }
                        if start == 0 || stripe_bytes <= len as u64 {
                            return Ok((bytes, None));
                        }
                        spawn_blocking_io(move || {
                            let probe = CsvProbe::inspect(&bytes, delimiter, &options, true);
                            (bytes, probe)
                        })
                        .await
                        .map_err(|e| {
                            IoError::internal(format!("CSV boundary probe failed: {e}")).into()
                        })
                    }));
                    start += len as u64;
                }
                JoinAllResults::new(reads).await
            }))?;
            for (bytes, probe) in probes {
                scanner.feed_probe(&bytes, probe)?;
                cursor += bytes.len() as u64;
            }
        }
        return scanner.finish_checked_with_lines();
    }
    let mut f =
        AdmittedFile::open(key).map_err(|e| crate::local_access_error(Path::new(key), e))?;
    let mut buf = vec![0u8; chunk_sz];
    loop {
        let n = f
            .read(&mut buf)
            .map_err(|e| crate::local_access_error(Path::new(key), e))?;
        if n == 0 {
            break;
        }
        scanner.feed_checked(&buf[..n])?;
    }
    scanner.finish_checked_with_lines()
}

enum CsvField {
    /// Input bytes of an unquoted (`false`) or quoted (`true`) field without escapes.
    Borrowed(std::ops::Range<usize>, bool),
    Unescaped(std::ops::Range<usize>),
}

#[derive(Default)]
pub(crate) struct CsvRecord {
    fields: Vec<CsvField>,
    unescaped: Vec<u8>,
}

impl CsvRecord {
    pub(crate) fn len(&self) -> usize {
        self.fields.len()
    }

    /// A quoted field is literal text: `""` is an empty string rather than a missing value.
    pub(crate) fn quoted(&self, index: usize) -> bool {
        matches!(
            self.fields[index],
            CsvField::Borrowed(_, true) | CsvField::Unescaped(_)
        )
    }

    pub(crate) fn get<'a>(
        &'a self,
        input: &'a [u8],
        index: usize,
    ) -> exn::Result<&'a str, IoError> {
        let bytes = match &self.fields[index] {
            CsvField::Borrowed(range, _) => &input[range.clone()],
            CsvField::Unescaped(range) => &self.unescaped[range.clone()],
        };
        std::str::from_utf8(bytes).map_err(|e| {
            IoError::data_corruption(format!("Invalid UTF-8 in CSV field: {e}")).into()
        })
    }
}

// High bits of the bytes equal to the search byte, without cross-byte carries.
#[inline]
fn byte_matches(word: u64, needle: u8) -> u64 {
    let x = word ^ u64::from_le_bytes([needle; 8]);
    const LOW: u64 = 0x7f7f_7f7f_7f7f_7f7f;
    !((x & LOW).wrapping_add(LOW) | x | LOW)
}

#[inline]
pub(crate) fn visit_separators<B>(
    bytes: &[u8],
    needles: [u8; 3],
    mut visit: impl FnMut(usize) -> ControlFlow<B>,
) -> ControlFlow<B> {
    let (words, tail) = bytes.as_chunks::<8>();
    for (index, chunk) in words.iter().enumerate() {
        let word = u64::from_le_bytes(*chunk);
        let mut matches = byte_matches(word, needles[0])
            | byte_matches(word, needles[1])
            | byte_matches(word, needles[2]);
        while matches != 0 {
            visit(index * 8 + matches.trailing_zeros() as usize / 8)?;
            matches &= matches - 1;
        }
    }
    for (i, byte) in tail.iter().enumerate() {
        if needles.contains(byte) {
            visit(words.len() * 8 + i)?;
        }
    }
    ControlFlow::Continue(())
}

/// The caller has validated the complete block as UTF-8. ASCII separator offsets
/// can therefore address fields directly without validating each field again.
pub(crate) fn plain_records<E>(
    text: &str,
    delimiter: u8,
    mut visit: impl FnMut(usize, &[usize], usize) -> Result<bool, E>,
) -> Result<bool, E> {
    let bytes = text.as_bytes();
    let mut row = 0;
    let mut ends = Vec::new();
    let scanned = visit_separators(bytes, [delimiter, b'\r', b'\n'], |pos| {
        if pos < row {
            return ControlFlow::Continue(());
        } // LF of the preceding CRLF.
        ends.push(pos);
        if bytes[pos] != delimiter {
            let next =
                pos + 1 + usize::from(bytes[pos] == b'\r' && bytes.get(pos + 1) == Some(&b'\n'));
            match visit(row, &ends, next - row) {
                Ok(true) => {}
                result => return ControlFlow::Break(result),
            }
            ends.clear();
            row = next;
        }
        ControlFlow::Continue(())
    });
    if let ControlFlow::Break(result) = scanned {
        return result;
    }
    if row != bytes.len() {
        ends.push(bytes.len());
        return visit(row, &ends, bytes.len() - row);
    }
    Ok(true)
}

/// Dependency-free RFC 4180 CSV/TSV cursor.
pub(crate) struct CsvCursor<'a> {
    data: &'a [u8],
    pub(crate) pos: usize,
    pub(crate) line: usize,
    pub(crate) record_line: usize,
    pub(crate) line_prev_cr: bool,
    skip_blank: bool,
    delim: u8,
    options: &'a TextScanOptions,
}

impl<'a> CsvCursor<'a> {
    pub(crate) fn new(data: &'a [u8], delim: u8, options: &'a TextScanOptions) -> Self {
        let pos = if data.starts_with(&[0xEF, 0xBB, 0xBF]) {
            3
        } else {
            0
        };
        Self {
            data,
            pos,
            line: 1,
            record_line: 1,
            line_prev_cr: false,
            skip_blank: false,
            delim,
            options,
        }
    }

    pub(crate) fn skip_records(
        &mut self,
        count: usize,
        ignore_errors: bool,
    ) -> exn::Result<(), IoError> {
        let mut fields = CsvRecord::default();
        for _ in 0..count {
            if !self.next_fields(&mut fields, ignore_errors)? {
                break;
            }
        }
        Ok(())
    }

    fn recover_record(&mut self, start: usize) {
        let mut scanner = CsvStripeScanner::new(1, self.delim, self.options, 0);
        for bytes in self.data[start..].chunks(1024) {
            scanner.feed(bytes);
            if let Some(&(_, end)) = scanner.stripes.first() {
                self.pos = start + end as usize;
                return;
            }
        }
        // An unclosed quote has no following logical boundary. Resume at the next line.
        self.pos = self.data[start..]
            .iter()
            .position(|&b| b == b'\n')
            .map_or(self.data.len(), |i| start + i + 1);
    }

    pub(crate) fn next_valid(
        &mut self,
        row: &mut Vec<String>,
        ignore_errors: bool,
    ) -> exn::Result<bool, IoError> {
        loop {
            let start = self.pos;
            self.record_line = self.line;
            match self.next_record(row) {
                Ok(true) if self.skip_blank && matches!(self.data[start], b'\r' | b'\n') => {
                    self.line +=
                        count_newlines(&self.data[start..self.pos], &mut self.line_prev_cr);
                    continue;
                }
                Err(_) if ignore_errors => {
                    self.recover_record(start);
                    self.line +=
                        count_newlines(&self.data[start..self.pos], &mut self.line_prev_cr);
                }
                Ok(res) => {
                    self.line +=
                        count_newlines(&self.data[start..self.pos], &mut self.line_prev_cr);
                    return Ok(res);
                }
                Err(err) => {
                    self.line +=
                        count_newlines(&self.data[start..self.pos], &mut self.line_prev_cr);
                    return Err(err);
                }
            }
        }
    }

    /// Consumes a field separator (`delim`) or record terminator (`\r\n`, `\r`, `\n`, or EOF).
    /// Returns `Some(true)` when the record finished, `Some(false)` when another field follows,
    /// or `None` if an unexpected non-separator byte sits at `self.pos`.
    fn consume_separator(&mut self) -> Option<bool> {
        if self.pos >= self.data.len() {
            return Some(true);
        }
        let b = self.data[self.pos];
        if b == self.delim {
            self.pos += 1;
            Some(false)
        } else if b == b'\r' {
            self.pos += 1;
            if self.pos < self.data.len() && self.data[self.pos] == b'\n' {
                self.pos += 1;
            }
            Some(true)
        } else if b == b'\n' {
            self.pos += 1;
            Some(true)
        } else {
            None
        }
    }

    pub(crate) fn next_record(&mut self, out: &mut Vec<String>) -> exn::Result<bool, IoError> {
        let mut record = CsvRecord::default();
        if !self.read_fields(&mut record)? {
            return Ok(false);
        }
        out.clear();
        for pos in 0..record.len() {
            out.push(record.get(self.data, pos)?.to_owned());
        }
        Ok(true)
    }

    pub(crate) fn next_fields(
        &mut self,
        row: &mut CsvRecord,
        ignore_errors: bool,
    ) -> exn::Result<bool, IoError> {
        loop {
            let start = self.pos;
            self.record_line = self.line;
            match self.read_fields(row) {
                Ok(true) if self.skip_blank && matches!(self.data[start], b'\r' | b'\n') => {
                    self.line +=
                        count_newlines(&self.data[start..self.pos], &mut self.line_prev_cr);
                    continue;
                }
                Err(_) if ignore_errors => {
                    self.recover_record(start);
                    self.line +=
                        count_newlines(&self.data[start..self.pos], &mut self.line_prev_cr);
                }
                Ok(res) => {
                    self.line +=
                        count_newlines(&self.data[start..self.pos], &mut self.line_prev_cr);
                    return Ok(res);
                }
                Err(err) => {
                    self.line +=
                        count_newlines(&self.data[start..self.pos], &mut self.line_prev_cr);
                    return Err(err);
                }
            }
        }
    }

    fn read_fields(&mut self, out: &mut CsvRecord) -> exn::Result<bool, IoError> {
        out.fields.clear();
        out.unescaped.clear();
        if self.pos >= self.data.len() {
            return Ok(false);
        }
        let quote_byte = self.options.quote;
        let escape_byte = self.options.escape.unwrap_or(quote_byte);
        loop {
            let field = if self.data.get(self.pos) == Some(&quote_byte) {
                self.pos += 1;
                let mut start = self.pos;
                let saved = out.unescaped.len();
                let mut escaped = false;
                loop {
                    let Some(relative) = visit_separators(
                        &self.data[start..],
                        [quote_byte, escape_byte, quote_byte],
                        ControlFlow::Break,
                    )
                    .break_value() else {
                        self.pos = self.data.len();
                        exn::bail!(IoError::data_corruption("Unterminated quoted CSV field"));
                    };
                    let quote = start + relative;
                    self.pos = quote + 1;
                    if self.data[quote] == escape_byte
                        && self
                            .data
                            .get(self.pos)
                            .is_some_and(|&next| next == quote_byte || next == escape_byte)
                    {
                        escaped = true;
                        out.unescaped.extend_from_slice(&self.data[start..quote]);
                        out.unescaped.push(self.data[self.pos]);
                        self.pos += 1;
                        start = self.pos;
                        continue;
                    }
                    if self.data[quote] != quote_byte {
                        out.unescaped.extend_from_slice(&self.data[start..=quote]);
                        escaped = true;
                        start = self.pos;
                        continue;
                    }
                    if escaped {
                        out.unescaped.extend_from_slice(&self.data[start..quote]);
                        break CsvField::Unescaped(saved..out.unescaped.len());
                    }
                    break CsvField::Borrowed(start..quote, true);
                }
            } else {
                let start = self.pos;
                self.pos += visit_separators(
                    &self.data[start..],
                    [self.delim, b'\r', b'\n'],
                    ControlFlow::Break,
                )
                .break_value()
                .unwrap_or(self.data.len() - start);
                CsvField::Borrowed(start..self.pos, false)
            };
            out.fields.push(field);
            // Validate even unprojected text.
            out.get(self.data, out.len() - 1)?;
            loop {
                match self.consume_separator() {
                    Some(true) => return Ok(true),
                    Some(false) => break,
                    None if self.data[self.pos].is_ascii_whitespace() => self.pos += 1,
                    None => exn::bail!(IoError::data_corruption(
                        "Unexpected character after closing CSV quote"
                    )),
                }
            }
        }
    }
}

pub(crate) fn map_csv_headers(names: &[String], schema: &Schema) -> Arc<[Option<usize>]> {
    let mut used = vec![false; names.len()];
    schema
        .fields
        .iter()
        .map(|field| {
            let i = names
                .iter()
                .enumerate()
                .position(|(i, n)| !used[i] && *n == field.name)?;
            used[i] = true;
            Some(i)
        })
        .collect()
}

pub(crate) fn normalize_csv_names(names: &mut [String]) {
    for (i, name) in names.iter_mut().enumerate() {
        if name.trim().is_empty() {
            *name = format!("column_{i}");
        }
    }
}

pub(crate) fn csv_columns(
    cursor: &mut CsvCursor<'_>,
    options: &TextScanOptions,
) -> exn::Result<Vec<String>, IoError> {
    let mut names = Vec::new();
    let start = cursor.pos;
    let start_line = cursor.line;
    let start_record_line = cursor.record_line;
    let start_prev_cr = cursor.line_prev_cr;
    if !cursor.next_valid(&mut names, !options.has_header() && options.ignore_errors)?
        || names.is_empty()
    {
        exn::bail!(IoError::data_corruption("CSV/TSV file has no header row"));
    }
    // Skip physical blank lines before inference loses quoting information.
    cursor.skip_blank = names.len() > 1;
    if !options.has_header() {
        cursor.pos = start;
        cursor.line = start_line;
        cursor.record_line = start_record_line;
        cursor.line_prev_cr = start_prev_cr;
        return Ok((0..names.len()).map(|i| format!("column{i}")).collect());
    }
    normalize_csv_names(&mut names);
    Ok(names)
}

pub(crate) fn sniff_delimiter(sample: &[u8], options: &TextScanOptions, truncated: bool) -> u8 {
    let mut best = (1, b',');
    for delim in *b",;\t|" {
        let mut cursor = CsvCursor::new(sample, delim, options);
        if cursor
            .skip_records(options.skip_leading_records, options.ignore_errors)
            .is_err()
        {
            continue;
        }
        let mut row = Vec::new();
        let mut width = 0;
        let mut count = 0;
        while count < 32 {
            match cursor.next_record(&mut row) {
                Ok(true) if truncated && cursor.pos == sample.len() => break,
                Ok(true) if row.len() == 1 && row[0].is_empty() => continue,
                Ok(true) if count == 0 => {
                    width = row.len();
                    if width < 2 {
                        break;
                    }
                    if delim == b',' {
                        return delim;
                    }
                }
                Ok(true) if width == row.len() => {}
                Ok(false) => break,
                Err(_) if truncated && cursor.pos == sample.len() => break,
                _ => {
                    width = 0;
                    break;
                }
            }
            count += 1;
        }
        if width > best.0 {
            best = (width, delim);
        }
    }
    best.1
}

pub(crate) fn valid_csv_width(
    file_key: &str,
    line: usize,
    actual: usize,
    count: usize,
    options: &TextScanOptions,
) -> exn::Result<bool, IoError> {
    if actual > count || (!options.null_padding && actual < count) {
        if options.ignore_errors {
            return Ok(false);
        }
        exn::bail!(IoError::data_corruption(
            crate::text_source::format_csv_error(
                file_key,
                Some(line),
                &format!("record has {actual} columns, expected {count}"),
            )
        ));
    }
    Ok(true)
}
