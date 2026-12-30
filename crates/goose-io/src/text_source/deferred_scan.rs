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
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;

use bytes::Buf;
use bytes::Bytes;
use bytes::BytesMut;

use crate::IoError;
use crate::local_io::AdmittedFile;
use crate::object_store::ObjectStore;
use crate::opendal_store::is_remote_uri;
use crate::table_source::CustomMorsel;
use crate::table_source::IoMorsel;
use crate::text_source::CSV_SCAN_CHUNK_BYTES;
use crate::text_source::CsvColumns;
use crate::text_source::TextFormat;
use crate::text_source::TextMorsel;
use crate::text_source::TextMorselPayload;
use crate::text_source::TextScanOptions;
use crate::text_source::csv;
use crate::text_source::csv::CsvCursor;
use crate::text_source::csv::CsvProbe;
use crate::text_source::csv::CsvRecord;
use crate::text_source::csv::CsvStripeScanner;
use crate::text_source::document;
use crate::text_source::format_csv_error;
use crate::text_source::open_text_file;
use crate::text_source::wrap_csv_error;
use crate::text_stream::MAX_TEXT_RECORD_BYTES;
use crate::text_stream::TextCompression;
use crate::text_stream::TextRecords;

pub(crate) struct CsvScan {
    groups: Vec<parking_lot::Mutex<CsvFiles>>,
    store: Option<Arc<dyn ObjectStore>>,
    stripe_bytes: usize,
    estimated_splits: usize,
}

enum ActiveDeferredFile {
    Csv(CsvFile),
    Json(JsonFile),
}

struct CsvFiles {
    files: std::vec::IntoIter<TextMorsel>,
    active: Option<ActiveDeferredFile>,
    error: Option<IoError>,
}

enum CsvInput {
    Local(AdmittedFile),
    Decoded(Box<dyn std::io::BufRead + Send>),
    Remote,
}

struct CsvFile {
    template: TextMorsel,
    scanner: Option<CsvStripeScanner>,
    columns: Option<CsvColumns>,
    // Unclaimed bytes begin at base; the next read starts at base + pending.len().
    base: u64,
    line: usize,
    line_prev_cr: bool,
    pending: BytesMut,
    input: CsvInput,
}

pub(crate) fn estimated_splits(files: &[TextMorsel], stripe_bytes: u64) -> usize {
    files
        .iter()
        .map(|file| {
            usize::try_from(file.file_len.div_ceil(stripe_bytes.max(1)))
                .unwrap_or(usize::MAX)
                .max(if file.compression == TextCompression::None {
                    1
                } else {
                    2
                })
        })
        .fold(0usize, usize::saturating_add)
}

impl CsvScan {
    pub(crate) fn new(
        files: Vec<TextMorsel>,
        store: Option<Arc<dyn ObjectStore>>,
        stripe_bytes: u64,
        drivers: usize,
    ) -> Self {
        let estimated_splits =
            estimated_splits(&files, stripe_bytes.min(CSV_SCAN_CHUNK_BYTES as u64));
        // On-disk bytes do not bound how many decompressed blocks drivers can parse.
        let estimated_splits = if files
            .iter()
            .any(|f| f.compression != TextCompression::None && !f.is_json_document())
        {
            estimated_splits.max(drivers)
        } else {
            estimated_splits
        };
        // Independent file groups fetch in parallel. A single ordered driver visits the
        // contiguous groups in file order. Drivers on one large file share only its framing.
        let group_len = files.len().div_ceil(drivers.max(1)).max(1);
        let mut remaining = files.into_iter();
        let mut groups = Vec::new();
        while remaining.len() != 0 {
            let files = remaining
                .by_ref()
                .take(group_len)
                .collect::<Vec<_>>()
                .into_iter();
            groups.push(parking_lot::Mutex::new(CsvFiles {
                files,
                active: None,
                error: None,
            }));
        }
        Self {
            groups,
            store,
            stripe_bytes: usize::try_from(stripe_bytes).unwrap_or(usize::MAX),
            estimated_splits,
        }
    }
}

impl goose_vector::MorselCursor for CsvScan {
    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        for group in &mut self.groups {
            let files = group.get_mut();
            for file in files.files.as_mut_slice() {
                file.project_variant_paths(fields);
            }
            if let Some(ActiveDeferredFile::Json(active)) = &mut files.active {
                active.template.project_variant_paths(fields);
            }
        }
    }

    fn supports_sibling_variant_leaves(&self) -> bool {
        true
    }

    fn project_variant_leaves(&mut self, leaves: &[goose_vector::VariantLeaf]) -> bool {
        let mut update = Vec::new();
        for group in &mut self.groups {
            let files = group.get_mut();
            if files.active.is_some() {
                return false;
            }
            for file in files.files.as_mut_slice() {
                let Some(mapped) = file.physical_leaves(leaves) else {
                    return false;
                };
                update.push((file, mapped));
            }
        }
        for (file, mapped) in update {
            if let TextMorselPayload::Jsonl { leaves, .. } = &mut file.payload {
                *leaves = mapped;
            }
        }
        true
    }

    fn estimated_splits(&self) -> usize {
        self.estimated_splits
    }

    fn next(
        &self,
        driver: usize,
        max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        for offset in 0..self.groups.len() {
            let index = (driver + offset) % self.groups.len();
            let mut files = self.groups[index].lock();
            if let Some(error) = &files.error {
                return Err(error.clone().into());
            }
            match files.next(
                self.store.as_ref(),
                self.stripe_bytes,
                max_window_bytes,
                cancelled,
            ) {
                Ok(None) => continue,
                Ok(morsel) => return Ok(morsel),
                Err(error) => {
                    files.error = Some((*error).clone());
                    return Err(error);
                }
            }
        }
        Ok(None)
    }
}

impl CsvFiles {
    fn next(
        &mut self,
        store: Option<&Arc<dyn ObjectStore>>,
        stripe_bytes: usize,
        max_window_bytes: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        loop {
            if cancelled() {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "CSV scan cancelled"
                ));
            }
            if self.active.is_none() {
                let Some(file) = self.files.next() else {
                    return Ok(None);
                };
                if file.is_json_document() {
                    return Ok(Some((IoMorsel::custom(file), 0)));
                }
                if file.format == TextFormat::Jsonl {
                    self.active = Some(ActiveDeferredFile::Json(JsonFile::new(
                        file,
                        store,
                        max_window_bytes,
                    )?));
                } else {
                    let csv = if file.compression == TextCompression::None {
                        CsvFile::new(file)?
                    } else {
                        let input = open_text_file(&file.file_key, store, file.file_len)?;
                        let decoder = file
                            .compression
                            .decode_with_window(input, max_window_bytes / 4)?;
                        CsvFile::for_framing(file, CsvInput::Decoded(decoder))
                    };
                    self.active = Some(ActiveDeferredFile::Csv(csv));
                }
            }
            match self.active.as_mut().expect("active file opened") {
                ActiveDeferredFile::Json(stream) => {
                    if let Some(morsel) = stream.next(stripe_bytes, max_window_bytes, cancelled)? {
                        let bytes = morsel.buffered_text.as_ref().map_or(0, Bytes::len);
                        return Ok(Some((IoMorsel::custom(morsel), bytes)));
                    }
                    self.active = None;
                }
                ActiveDeferredFile::Csv(active) => {
                    if let Some(morsel) =
                        active.next(store, stripe_bytes, max_window_bytes, cancelled)?
                    {
                        let bytes = morsel.buffered_text.as_ref().map_or(0, Bytes::len);
                        return Ok(Some((IoMorsel::custom(morsel), bytes)));
                    }
                    if active.scanner.is_none() {
                        if !matches!(active.input, CsvInput::Decoded(_))
                            && active.template.options.has_header()
                            && active.columns.is_none()
                        {
                            exn::bail!(IoError::data_corruption(format_csv_error(
                                &active.template.file_key,
                                Some(1),
                                "CSV/TSV file has no header row",
                            )));
                        }
                        self.active = None;
                    }
                }
            }
        }
    }
}

impl CsvFile {
    fn new(template: TextMorsel) -> exn::Result<Self, IoError> {
        let input =
            if is_remote_uri(&template.file_key) {
                CsvInput::Remote
            } else {
                CsvInput::Local(AdmittedFile::open(&template.file_key).map_err(|error| {
                    crate::local_access_error(Path::new(&template.file_key), error)
                })?)
            };
        Ok(Self::for_framing(template, input))
    }

    fn for_framing(template: TextMorsel, input: CsvInput) -> Self {
        let scanner = CsvStripeScanner::new(
            u64::MAX,
            template.options.delimiter_for(template.format),
            &template.options,
            template.options.skip_leading_records,
        );
        Self {
            template,
            scanner: Some(scanner),
            columns: None,
            base: 0,
            line: 1,
            line_prev_cr: false,
            pending: BytesMut::new(),
            input,
        }
    }

    fn next(
        &mut self,
        store: Option<&Arc<dyn ObjectStore>>,
        stripe_bytes: usize,
        window: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<TextMorsel>, IoError> {
        if self.scanner.is_none() {
            return Ok(None);
        }
        if matches!(self.input, CsvInput::Decoded(_)) {
            return self.next_decoded(stripe_bytes, window, cancelled);
        }
        let offset = self.base + self.pending.len() as u64;
        let range = if offset < self.template.file_len {
            // Reserve space for an unfinished record. Only extend a record past the normal
            // stripe target when the remaining decoder window can hold it.
            let request = stripe_bytes
                .min(CSV_SCAN_CHUNK_BYTES)
                .min((window / 2).max(1))
                .min(window.saturating_sub(self.pending.len()))
                .min(usize::try_from(self.template.file_len - offset).unwrap_or(usize::MAX));
            if request == 0 {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::MemoryLimitExceeded,
                    "CSV record exceeds the available scan window"
                ));
            }
            goose_vector::ScanByteBudget::current().charge(request)?;
            let previous = self.pending.len();
            match &mut self.input {
                CsvInput::Local(file) => {
                    self.pending.resize(previous + request, 0);
                    file.read_exact(&mut self.pending[previous..])
                        .map_err(crate::text_stream::text_read_error)?;
                }
                CsvInput::Remote => {
                    let store =
                        store.ok_or_else(|| IoError::internal("Missing CSV object store"))?;
                    let bytes = crate::object_store::admitted_range(
                        store,
                        &self.template.file_key,
                        offset,
                        request,
                    )?;
                    if bytes.len() != request {
                        exn::bail!(IoError::data_corruption("Incomplete CSV range"));
                    }
                    self.pending.extend_from_slice(&bytes);
                }
                CsvInput::Decoded(_) => unreachable!("decoded handled above"),
            }
            let scanner = self.scanner.as_mut().expect("CSV scanner active");
            scanner.feed_checked(&self.pending[previous..])?;
            Some(scanner.take_complete_records())
        } else {
            self.scanner
                .take()
                .map(|scanner| scanner.finish_checked())
                .transpose()?
                .and_then(|(_, spans)| spans.into_iter().next())
        };
        self.consume_range(range)
    }

    fn next_decoded(
        &mut self,
        stripe: usize,
        window: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<TextMorsel>, IoError> {
        let target = stripe.min(CSV_SCAN_CHUNK_BYTES).min(window / 2).max(1);
        let CsvInput::Decoded(reader) = &mut self.input else {
            unreachable!("compressed input");
        };
        let scanner = self.scanner.as_mut().expect("active CSV scanner");
        scanner.set_record_window(window / 4);
        let mut remaining = target.min(window.saturating_sub(self.pending.len()));
        if remaining == 0 {
            exn::bail!(IoError::new(
                goose_ir::ErrorCode::MemoryLimitExceeded,
                "CSV record exceeds the available scan window"
            ));
        }
        let mut eof = false;
        while remaining > 0 {
            if cancelled() {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "CSV scan cancelled"
                ));
            }
            let buf = reader
                .fill_buf()
                .map_err(crate::text_stream::text_read_error)?;
            if buf.is_empty() {
                eof = true;
                break;
            }
            let n = remaining.min(buf.len());
            scanner.feed_checked(&buf[..n])?;
            self.pending.extend_from_slice(&buf[..n]);
            reader.consume(n);
            remaining -= n;
        }
        let range = scanner.take_complete_records();
        if eof && range.1 == range.0 {
            let scanner = self.scanner.take().expect("active CSV scanner");
            let (_, spans) = scanner.finish_checked()?;
            // Skip any leading records or BOM even if no output row is complete yet.
            let skip = (range.0 - self.base) as usize;
            self.line += csv::count_newlines(&self.pending[..skip], &mut self.line_prev_cr);
            self.pending.advance(skip);
            self.base = range.0;
            self.consume_range(spans.into_iter().next())
        } else {
            self.consume_range(Some(range))
        }
    }

    fn consume_range(
        &mut self,
        range: Option<(u64, u64)>,
    ) -> exn::Result<Option<TextMorsel>, IoError> {
        let Some((start, end)) = range else {
            return Ok(None);
        };
        let skip = (start - self.base) as usize;
        self.line += csv::count_newlines(&self.pending[..skip], &mut self.line_prev_cr);
        self.pending.advance(skip);
        let raw = self.pending.split_to((end - start) as usize).freeze();
        self.base = end;
        if raw.is_empty() {
            return Ok(None);
        }
        self.morsel(start, end, raw)
    }

    fn morsel(
        &mut self,
        start: u64,
        end: u64,
        mut raw: Bytes,
    ) -> exn::Result<Option<TextMorsel>, IoError> {
        let options = &self.template.options;
        let mut start = start;
        if self.columns.is_none() {
            let mut cursor =
                CsvCursor::new(&raw, options.delimiter_for(self.template.format), options);
            cursor.pos = 0;
            cursor.line = self.line;
            cursor.record_line = self.line;
            cursor.line_prev_cr = self.line_prev_cr;
            let mut fields = CsvRecord::default();
            if !cursor
                .next_fields(&mut fields, !options.has_header() && options.ignore_errors)
                .map_err(|e| wrap_csv_error(&self.template.file_key, Some(cursor.record_line), e))?
            {
                return Ok(None);
            }
            self.columns = Some(CsvColumns::from_record(
                &raw,
                &fields,
                &self.template.physical_schema,
                options.has_header(),
                &self.template.physical_hive_values,
            )?);
            if options.has_header() {
                let consumed = cursor.pos;
                self.line += csv::count_newlines(&raw[..consumed], &mut self.line_prev_cr);
                raw.advance(consumed);
                start += consumed as u64;
            }
        }
        if raw.is_empty() {
            return Ok(None);
        }
        let start_line = self.line;
        self.line += csv::count_newlines(&raw, &mut self.line_prev_cr);
        Ok(Some(self.data_morsel(start, end, start_line, raw)))
    }

    fn data_morsel(&mut self, start: u64, end: u64, start_line: usize, raw: Bytes) -> TextMorsel {
        let columns = self.columns.as_ref().expect("CSV columns resolved");
        let mut morsel = self.template.clone();
        morsel.byte_start = start;
        morsel.byte_end = end;
        morsel.payload = TextMorselPayload::Csv {
            prefix: None,
            start_line: Some(start_line),
            file_col_count: columns.count,
            positions: columns.positions.clone(),
        };
        morsel.buffered_text = Some(raw);
        self.template.stripe_idx += 1;
        morsel
    }
}

// Document framing can span lines and top-level array elements.
struct JsonFile {
    template: TextMorsel,
    records: document::DocumentRecords<Box<dyn std::io::BufRead + Send>>,
    row: Vec<u8>,
    offset: u64,
}

impl JsonFile {
    fn new(
        template: TextMorsel,
        store: Option<&Arc<dyn ObjectStore>>,
        window: usize,
    ) -> exn::Result<Self, IoError> {
        let input = open_text_file(&template.file_key, store, template.file_len)?;
        let buf = TextRecords::new(
            template.compression.decode_with_window(input, window / 4)?,
            None,
        )?;
        let mut records =
            document::DocumentRecords::new(buf.into_inner(), template.is_json_document());
        let mut row = Vec::new();
        let limit = (window / 4).clamp(1, MAX_TEXT_RECORD_BYTES);
        for _ in 0..template.options.skip_leading_records {
            if !records.next(&mut row, limit, false)? {
                break;
            }
        }
        Ok(Self {
            template,
            records,
            row,
            offset: 0,
        })
    }

    fn next(
        &mut self,
        stripe: usize,
        window: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<TextMorsel>, IoError> {
        let target = stripe.min(CSV_SCAN_CHUNK_BYTES).min(window / 2).max(1);
        let limit = (window / 4).clamp(1, MAX_TEXT_RECORD_BYTES);
        let mut bytes = BytesMut::new();
        while bytes.len() < target {
            if cancelled() {
                exn::bail!(IoError::new(
                    goose_ir::ErrorCode::Cancelled,
                    "Text scan cancelled"
                ));
            }
            if !self.records.next(&mut self.row, limit, false)? {
                break;
            }
            if !self.row.ends_with(b"\n") {
                self.row.push(b'\n');
            }
            bytes.extend_from_slice(&self.row);
        }
        if bytes.is_empty() {
            return Ok(None);
        }
        let mut morsel = self.template.clone();
        morsel.byte_start = self.offset;
        self.offset += bytes.len() as u64;
        morsel.byte_end = self.offset;
        morsel.buffered_text = Some(bytes.freeze());
        self.template.stripe_idx += 1;
        Ok(Some(morsel))
    }
}

struct PositionalBlock {
    morsel: TextMorsel,
    prefix: BytesMut,
    first_end: Option<usize>,
}

impl PositionalBlock {
    fn finish(mut self) -> (IoMorsel, usize) {
        let data = self.morsel.buffered_text.as_mut().expect("positional data");
        let len = self.prefix.len() + data.len();
        if !self.prefix.is_empty() {
            if let Some(end) = self.first_end {
                self.prefix.extend_from_slice(&data.split_to(end));
                if let TextMorselPayload::Csv { prefix, .. } = &mut self.morsel.payload {
                    *prefix = Some(self.prefix.freeze());
                }
            } else {
                self.prefix.extend_from_slice(data);
                *data = self.prefix.freeze();
            }
        }
        (IoMorsel::custom(self.morsel), len)
    }
}

impl CsvFile {
    fn frame_positional(
        &mut self,
        start: u64,
        data: Bytes,
        summary: Option<CsvProbe>,
        window: usize,
    ) -> exn::Result<Option<PositionalBlock>, IoError> {
        if self.pending.len().saturating_add(data.len()) > window {
            exn::bail!(IoError::new(
                goose_ir::ErrorCode::MemoryLimitExceeded,
                "CSV record exceeds the available scan window"
            ));
        }
        let scanner = self.scanner.as_mut().expect("range precedes final byte");
        let first_end = scanner.feed_probe(&data, summary)?;
        let range = if start + data.len() as u64 == self.template.file_len {
            self.scanner
                .take()
                .expect("active scanner")
                .finish_checked()?
                .1
                .into_iter()
                .next()
        } else {
            Some(scanner.take_complete_records())
        };
        if let Some((from, to)) = range
            && self.columns.is_some()
            && from == self.base
            && to >= start
            && to > from
        {
            let cut = (to - start) as usize;
            let prefix = std::mem::take(&mut self.pending);
            let start_line = self.line;
            self.line += csv::count_newlines(&prefix, &mut self.line_prev_cr);
            self.line += csv::count_newlines(&data[..cut], &mut self.line_prev_cr);
            self.pending.extend_from_slice(&data[cut..]);
            self.base = to;
            return Ok(Some(PositionalBlock {
                morsel: self.data_morsel(from, to, start_line, data.slice(..cut)),
                prefix,
                first_end: first_end.filter(|&end| end <= cut),
            }));
        }
        self.pending.extend_from_slice(&data);
        Ok(self.consume_range(range)?.map(|morsel| PositionalBlock {
            morsel,
            prefix: BytesMut::new(),
            first_end: None,
        }))
    }
}

pub(crate) struct PositionalScan {
    files: Vec<PositionalFile>,
    stripe: usize,
    splits: usize,
}

struct PositionalFile {
    path: String,
    store: Option<Arc<dyn ObjectStore>>,
    delimiter: u8,
    options: Arc<TextScanOptions>,
    len: u64,
    next: std::sync::atomic::AtomicU64,
    reader: OnceLock<Result<crate::PreadFile, IoError>>,
    state: parking_lot::Mutex<(CsvFile, Option<IoError>)>,
    turn: parking_lot::Condvar,
}

impl PositionalScan {
    pub(crate) fn new(
        files: Vec<TextMorsel>,
        stripe: u64,
        store: Option<Arc<dyn ObjectStore>>,
    ) -> Self {
        let splits = estimated_splits(&files, stripe.min(CSV_SCAN_CHUNK_BYTES as u64));
        let files = files
            .into_iter()
            .map(|file| PositionalFile {
                path: file.file_key.clone(),
                store: store.clone().filter(|_| is_remote_uri(&file.file_key)),
                delimiter: file.options.delimiter_for(file.format),
                options: file.options.clone(),
                len: file.file_len,
                next: Default::default(),
                reader: Default::default(),
                state: parking_lot::Mutex::new((
                    CsvFile::for_framing(file, CsvInput::Remote),
                    None,
                )),
                turn: Default::default(),
            })
            .collect();
        Self {
            files,
            stripe: usize::try_from(stripe)
                .unwrap_or(usize::MAX)
                .min(CSV_SCAN_CHUNK_BYTES),
            splits,
        }
    }
}

impl goose_vector::MorselCursor for PositionalScan {
    fn estimated_splits(&self) -> usize {
        self.splits
    }

    fn next(
        &self,
        driver: usize,
        window: usize,
        cancelled: &dyn Fn() -> bool,
    ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
        let size = self.stripe.min((window / 2).max(1)).max(1) as u64;
        for n in 0..self.files.len() {
            let file = &self.files[(driver + n) % self.files.len()];
            loop {
                if cancelled() {
                    exn::bail!(IoError::new(
                        goose_ir::ErrorCode::Cancelled,
                        "CSV scan cancelled"
                    ));
                }
                let start = match file.next.try_update(
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                    |pos| (pos < file.len).then(|| pos.saturating_add(size).min(file.len)),
                ) {
                    Ok(start) => start,
                    Err(_) => break,
                };
                let len = (file.len - start).min(size) as usize;
                let read = || -> exn::Result<Bytes, IoError> {
                    goose_vector::ScanByteBudget::current().charge(len)?;
                    if let Some(store) = &file.store {
                        let data =
                            crate::object_store::admitted_range(store, &file.path, start, len)?;
                        if data.len() != len {
                            exn::bail!(IoError::data_corruption("Incomplete CSV range"));
                        }
                        return Ok(data);
                    }
                    let reader = file
                        .reader
                        .get_or_init(|| {
                            crate::PreadFile::open(Path::new(&file.path)).map_err(|e| (*e).clone())
                        })
                        .as_ref()
                        .map_err(Clone::clone)?;
                    reader.read_bytes_at(start, len)
                };
                // Reads can complete out of order. Frame them in byte order to preserve
                // multiline quoting and exactly-once record ownership.
                let data = read().map(|data| {
                    let summary = CsvProbe::inspect(
                        &data,
                        file.delimiter,
                        &file.options,
                        file.store.is_some(),
                    );
                    (data, summary)
                });
                let mut state = file.state.lock();
                let (data, summary) = match data {
                    Ok(data) => data,
                    Err(e) => {
                        state.1 = Some((*e).clone());
                        file.turn.notify_all();
                        return Err(e);
                    }
                };
                file.turn.wait_while(&mut state, |(framer, error)| {
                    error.is_none() && framer.base + framer.pending.len() as u64 != start
                });
                if let Some(e) = &state.1 {
                    return Err(e.clone().into());
                }
                let result = state.0.frame_positional(start, data, summary, window);
                if let Err(e) = &result {
                    state.1 = Some((**e).clone());
                }
                file.turn.notify_all();
                drop(state);
                if let Some(block) = result? {
                    return Ok(Some(block.finish()));
                }
            }
        }
        Ok(None)
    }
}
