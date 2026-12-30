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
use std::io::BufReader;
use std::io::Read;
use std::io::{self};

use goose_ir::ErrorCode;

use crate::IoError;

const TEXT_BUFFER_BYTES: usize = 64 * 1024;
pub(crate) const MAX_TEXT_RECORD_BYTES: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum TextCompression {
    #[default]
    None,
    Gzip,
    Zstd,
}

impl TextCompression {
    /// Compresses `bytes` using `self` for streaming text-scan test fixtures.
    #[cfg(feature = "test-utils")]
    pub fn encode_fixture(self, bytes: &[u8]) -> io::Result<Vec<u8>> {
        match self {
            Self::None => Ok(bytes.to_vec()),
            Self::Gzip => {
                let mut encoded = Vec::new();
                flate2::read::GzEncoder::new(bytes, flate2::Compression::fast())
                    .read_to_end(&mut encoded)?;
                Ok(encoded)
            }
            Self::Zstd => zstd::stream::encode_all(bytes, 1),
        }
    }

    pub(crate) fn detect(bytes: &[u8]) -> Self {
        if bytes.starts_with(&[0x1f, 0x8b]) {
            Self::Gzip
        } else if bytes.starts_with(&[0x28, 0xb5, 0x2f, 0xfd]) {
            Self::Zstd
        } else {
            Self::None
        }
    }

    pub(crate) fn location(location: &str) -> (&str, Self) {
        let clean = crate::glob_hive::data_path(location);
        if let Some((stem, ext)) = clean.rsplit_once('.') {
            if ext.eq_ignore_ascii_case("gz") {
                return (stem, Self::Gzip);
            }
            if ext.eq_ignore_ascii_case("zst") {
                return (stem, Self::Zstd);
            }
        }
        (clean, Self::None)
    }

    pub(crate) fn decode(
        self,
        input: impl Read + Send + 'static,
    ) -> exn::Result<Box<dyn BufRead + Send>, IoError> {
        self.decode_with_window(input, TEXT_BUFFER_BYTES)
    }

    pub(crate) fn decode_with_window(
        self,
        input: impl Read + Send + 'static,
        max_window_bytes: usize,
    ) -> exn::Result<Box<dyn BufRead + Send>, IoError> {
        let buffer_bytes = max_window_bytes.clamp(1, TEXT_BUFFER_BYTES);
        let reader: Box<dyn Read + Send> = match self {
            Self::None => Box::new(input),
            Self::Gzip => Box::new(flate2::bufread::MultiGzDecoder::new(
                BufReader::with_capacity(buffer_bytes, input),
            )),
            Self::Zstd => {
                let mut decoder =
                    zstd::stream::read::Decoder::new(input).map_err(text_read_error)?;
                // Bound the codec's sliding window independently of the decompressed file size.
                decoder.window_log_max(25).map_err(text_read_error)?;
                Box::new(decoder)
            }
        };
        let reader = if self == Self::None {
            reader
        } else {
            metered_reader(reader)
        };
        Ok(Box::new(BufReader::with_capacity(buffer_bytes, reader)))
    }
}

pub(crate) fn metered_reader(reader: Box<dyn Read + Send>) -> Box<dyn Read + Send> {
    let budget = goose_vector::ScanByteBudget::current();
    if budget.requires_scan_credit() {
        Box::new(BudgetedReader { reader, budget })
    } else {
        reader
    }
}

struct BudgetedReader {
    reader: Box<dyn Read + Send>,
    budget: goose_vector::ScanByteBudget,
}

impl Read for BudgetedReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let max = self
            .budget
            .remaining()
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let size = buffer.len().min(usize::try_from(max).unwrap_or(usize::MAX));
        let read = self.reader.read(&mut buffer[..size])?;
        self.budget.charge(read).map_err(io::Error::other)?;
        Ok(read)
    }
}

pub fn text_read_error(error: io::Error) -> IoError {
    if let Some(error) = error.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return error.clone();
    }
    match error.kind() {
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof => {
            IoError::data_corruption(format!("Could not decode text stream: {error}"))
        }
        _ => IoError::transport(format!("Could not read text stream: {error}")),
    }
}

pub(crate) fn read_prefix(
    mut input: impl Read,
    max_bytes: usize,
) -> exn::Result<(Vec<u8>, bool), IoError> {
    let mut bytes = Vec::new();
    (&mut input)
        .take(max_bytes as u64)
        .read_to_end(&mut bytes)
        .map_err(text_read_error)?;
    let truncated = bytes.len() == max_bytes && input.read(&mut [0]).map_err(text_read_error)? != 0;
    Ok((bytes, truncated))
}

#[derive(Clone, Copy)]
enum CsvState {
    FieldStart,
    Plain,
    Quoted,
    Escape,
    Quote,
}

/// Bounded record framing for sequentially decoded text. Field validation stays in CsvCursor.
pub(crate) struct TextRecords {
    reader: Box<dyn BufRead + Send>,
    csv: Option<(u8, u8, u8)>,
    skip_lf: bool,
}

impl TextRecords {
    pub(crate) fn into_inner(self) -> Box<dyn BufRead + Send> {
        self.reader
    }

    pub(crate) fn new(
        mut reader: Box<dyn BufRead + Send>,
        csv: Option<(u8, u8, u8)>,
    ) -> exn::Result<Self, IoError> {
        let mut prefix = [0u8; 3];
        let mut n = 0;
        while n < prefix.len() {
            let read = reader.read(&mut prefix[n..]).map_err(text_read_error)?;
            if read == 0 {
                break;
            }
            n += read;
        }
        if prefix != [0xef, 0xbb, 0xbf] {
            reader = Box::new(io::Cursor::new(prefix[..n].to_vec()).chain(reader));
        }
        Ok(Self {
            reader,
            csv,
            skip_lf: false,
        })
    }

    pub(crate) fn next(
        &mut self,
        record: &mut Vec<u8>,
        max_bytes: usize,
    ) -> exn::Result<bool, IoError> {
        record.clear();
        if std::mem::take(&mut self.skip_lf)
            && self.reader.fill_buf().map_err(text_read_error)?.first() == Some(&b'\n')
        {
            self.reader.consume(1);
        }
        let mut state = CsvState::FieldStart;
        loop {
            let buf = self.reader.fill_buf().map_err(text_read_error)?;
            if buf.is_empty() {
                return Ok(!record.is_empty());
            }
            let end = if let Some((delimiter, quote, escape)) = self.csv {
                buf.iter().position(|&b| {
                    match state {
                        CsvState::Escape => {
                            state = CsvState::Quoted;
                            return false;
                        }
                        CsvState::Quoted => {
                            if b == quote {
                                state = CsvState::Quote;
                            } else if b == escape {
                                state = CsvState::Escape;
                            }
                            return false;
                        }
                        CsvState::Quote if quote == escape && b == quote => {
                            state = CsvState::Quoted;
                            return false;
                        }
                        CsvState::FieldStart if b == quote => {
                            state = CsvState::Quoted;
                            return false;
                        }
                        _ => {}
                    }
                    if matches!(b, b'\r' | b'\n') {
                        return true;
                    }
                    state = if b == delimiter {
                        CsvState::FieldStart
                    } else {
                        CsvState::Plain
                    };
                    false
                })
            } else {
                buf.iter().position(|&b| b == b'\n')
            };
            let n = end.map_or(buf.len(), |i| i + 1);
            if record.len().saturating_add(n) > max_bytes {
                exn::bail!(IoError::new(
                    ErrorCode::MemoryLimitExceeded,
                    format!("Text record exceeds the {max_bytes}-byte scan window"),
                ));
            }
            record.extend_from_slice(&buf[..n]);
            self.reader.consume(n);
            if let Some(i) = end {
                self.skip_lf = record[record.len() - n + i] == b'\r';
                return Ok(true);
            }
        }
    }
}
