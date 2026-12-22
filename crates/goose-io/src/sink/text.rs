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

use std::io::BufWriter;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::plan::CsvSinkOptions;
use goose_vector::RowVector;

use super::SinkConfig;
use super::SinkFormat;
use crate::TextCompression;
use crate::adaptive_encoder::EncoderProfile;
use crate::adaptive_encoder::ParquetEncodeReport;
use crate::error::IoError;
use crate::local_io::AdmittedFile;
use crate::parquet_writer::upload_error;

enum TextOutput {
    Remote(crate::parquet_writer::Upload),
    File {
        writer: BufWriter<AdmittedFile>,
        path: PathBuf,
    },
    Memory(Vec<u8>),
}

// Count bytes below the codec so the committed size includes the trailer.
struct TextSink {
    output: TextOutput,
    bytes: u64,
}

impl Write for TextSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = match &mut self.output {
            TextOutput::Remote(upload) => upload.write(bytes)?,
            TextOutput::File { writer, path } => writer
                .write(bytes)
                .map_err(|e| std::io::Error::other(crate::local_access_error(path, e)))?,
            TextOutput::Memory(buf) => buf.write(bytes)?,
        };
        self.bytes += n as u64;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        match &mut self.output {
            TextOutput::Remote(upload) => upload.flush(),
            TextOutput::File { writer, path } => writer
                .flush()
                .map_err(|e| std::io::Error::other(crate::local_access_error(path, e))),
            TextOutput::Memory(_) => Ok(()),
        }
    }
}

enum TextEncoder {
    Plain(TextSink),
    Gzip(Box<flate2::write::GzEncoder<TextSink>>),
    Zstd(Box<zstd::stream::write::Encoder<'static, TextSink>>),
}

impl TextEncoder {
    fn new(sink: TextSink, compression: TextCompression) -> std::io::Result<Self> {
        Ok(match compression {
            TextCompression::None => Self::Plain(sink),
            TextCompression::Gzip => Self::Gzip(Box::new(flate2::write::GzEncoder::new(
                sink,
                flate2::Compression::fast(),
            ))),
            TextCompression::Zstd => {
                let mut encoder = zstd::stream::write::Encoder::new(sink, 1)?;
                encoder.include_checksum(true)?;
                Self::Zstd(Box::new(encoder))
            }
        })
    }

    fn finish(self) -> exn::Result<TextSink, IoError> {
        let mut sink = match self {
            Self::Plain(sink) => sink,
            Self::Gzip(encoder) => encoder.finish().map_err(upload_error)?,
            Self::Zstd(encoder) => encoder.finish().map_err(upload_error)?,
        };
        sink.flush().map_err(upload_error)?;
        Ok(sink)
    }
}

pub(super) struct TextPartWriter {
    format: SinkFormat,
    csv: CsvSinkOptions,
    schema: Schema,
    encoder: TextEncoder,
    line_buf: Vec<u8>,
    held: usize,
    fixed: usize,
    rows_written: u64,
}

impl TextPartWriter {
    pub(super) fn new_remote(
        upload: crate::parquet_writer::Upload,
        schema: &Schema,
        config: &SinkConfig,
    ) -> exn::Result<Self, IoError> {
        Self::with_output(schema, config, TextOutput::Remote(upload))
    }

    pub(super) fn finish_remote(self) -> exn::Result<(String, u64, u64), IoError> {
        let sink = self.encoder.finish()?;
        let TextOutput::Remote(mut upload) = sink.output else {
            unreachable!("remote text upload")
        };
        let uri = crate::parquet_writer::ObjectWriter::complete(&mut upload)?;
        Ok((uri, self.rows_written, sink.bytes))
    }

    pub(super) fn new_file(
        path: &Path,
        schema: &Schema,
        config: &SinkConfig,
    ) -> exn::Result<Self, IoError> {
        let file = AdmittedFile::create(path).map_err(|e| crate::local_access_error(path, e))?;
        Self::with_output(
            schema,
            config,
            TextOutput::File {
                writer: BufWriter::with_capacity(64 * 1024, file),
                path: path.to_path_buf(),
            },
        )
    }

    pub(super) fn new_in_memory(
        schema: &Schema,
        config: &SinkConfig,
    ) -> exn::Result<Self, IoError> {
        Self::with_output(
            schema,
            config,
            TextOutput::Memory(Vec::with_capacity(64 * 1024)),
        )
    }

    fn with_output(
        schema: &Schema,
        config: &SinkConfig,
        output: TextOutput,
    ) -> exn::Result<Self, IoError> {
        let compression = config.text_file_compression().unwrap_or_default();
        let mut this = Self {
            format: config.format,
            csv: config.csv_write_options()?,
            schema: schema.clone(),
            encoder: TextEncoder::new(TextSink { output, bytes: 0 }, compression)
                .map_err(upload_error)?,
            held: 0,
            fixed: Self::initial_bytes(schema, compression),
            line_buf: Vec::with_capacity(4096),
            rows_written: 0,
        };
        if this.format == SinkFormat::Csv && this.csv.header {
            this.write_csv_header()?;
        }
        Ok(this)
    }

    fn write_csv_header(&mut self) -> exn::Result<(), IoError> {
        self.line_buf.clear();
        for (i, field) in self.schema.fields.iter().enumerate() {
            if i > 0 {
                self.line_buf.push(self.csv.delimiter);
            }
            write_csv_cell(&mut self.line_buf, &field.name, self.csv);
        }
        self.line_buf.push(b'\n');
        self.flush_line_buf()
    }

    fn flush_line_buf(&mut self) -> exn::Result<(), IoError> {
        match &mut self.encoder {
            TextEncoder::Plain(sink) => sink.write_all(&self.line_buf),
            TextEncoder::Gzip(encoder) => encoder.write_all(&self.line_buf),
            TextEncoder::Zstd(encoder) => encoder.write_all(&self.line_buf),
        }
        .map_err(upload_error)?;
        Ok(())
    }

    pub(super) fn initial_bytes(schema: &Schema, compression: TextCompression) -> usize {
        // Allow for the streaming codec window and its working buffers.
        let codec = match compression {
            TextCompression::None => 0,
            TextCompression::Gzip => 512 << 10,
            TextCompression::Zstd => 2 << 20,
        };
        codec
            + (64 << 10)
            + 4096.max(
                schema
                    .fields
                    .iter()
                    .map(|field| field.name.len() * 6 + 4)
                    .sum::<usize>(),
            )
    }

    pub(super) fn write_reserved(
        &mut self,
        batch: &RowVector,
        resize: &mut goose_vector::SinkMemoryReservation,
        relieve: &mut impl FnMut() -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        // Retain the largest line buffer. Escaped control bytes can expand sixfold.
        let fixed = self.fixed;
        let mut held = self.held;
        self.write_lines(batch, |row| {
            let bytes = fixed
                .saturating_add(
                    batch
                        .decoded_bytes_in_range(row..row + 1)
                        .saturating_mul(12),
                )
                .saturating_add(batch.columns.len().saturating_mul(64));
            if bytes > held {
                while let Err(err) = resize(bytes) {
                    if err.code != goose_ir::ErrorCode::MemoryLimitExceeded || !relieve()? {
                        return Err(err);
                    }
                }
                held = bytes;
            }
            Ok(())
        })?;
        self.held = held;
        Ok(())
    }

    pub(super) fn write_batch(&mut self, batch: &RowVector) -> exn::Result<(), IoError> {
        self.write_lines(batch, |_| Ok(()))
    }

    fn write_lines(
        &mut self,
        batch: &RowVector,
        mut reserve: impl FnMut(usize) -> exn::Result<(), IoError>,
    ) -> exn::Result<(), IoError> {
        for (column, field) in batch.columns.iter().zip(&self.schema.fields) {
            if !field.nullable
                && column
                    .null_bitmap()
                    .is_some_and(|valid| valid.count_ones() != column.len())
            {
                exn::bail!(IoError::type_mismatch(format!(
                    "Null in non-nullable column '{}'",
                    field.name
                )));
            }
        }
        for row in 0..batch.num_rows {
            reserve(row)?;
            self.line_buf.clear();
            match self.format {
                SinkFormat::Jsonl => {
                    self.line_buf.push(b'{');
                    for (col_idx, field) in self.schema.fields.iter().enumerate() {
                        if col_idx > 0 {
                            self.line_buf.push(b',');
                        }
                        write_json_escaped_str(&mut self.line_buf, &field.name);
                        self.line_buf.push(b':');
                        let sv = batch.column(col_idx).get_scalar(row);
                        write_scalar_as_json(&mut self.line_buf, &sv);
                    }
                    self.line_buf.extend_from_slice(b"}\n");
                }
                SinkFormat::Csv => {
                    for col_idx in 0..self.schema.len() {
                        if col_idx > 0 {
                            self.line_buf.push(self.csv.delimiter);
                        }
                        let sv = batch.column(col_idx).get_scalar(row);
                        write_scalar_as_csv(&mut self.line_buf, &sv, self.csv);
                    }
                    self.line_buf.push(b'\n');
                }
                _ => {
                    return Err(exn::Exn::new(IoError::internal(
                        "TextPartWriter only supports Jsonl and Csv formats",
                    )));
                }
            }
            self.flush_line_buf()?;
            self.rows_written += 1;
        }
        Ok(())
    }

    pub(super) fn estimated_bytes_written(&self) -> u64 {
        match &self.encoder {
            TextEncoder::Plain(sink) => sink.bytes,
            TextEncoder::Gzip(encoder) => encoder.get_ref().bytes,
            TextEncoder::Zstd(encoder) => encoder.get_ref().bytes,
        }
    }

    pub(super) fn finish_file(self) -> exn::Result<(PathBuf, u64, u64), IoError> {
        let sink = self.encoder.finish()?;
        let TextOutput::File { path, .. } = sink.output else {
            unreachable!("file text output")
        };
        Ok((path, self.rows_written, sink.bytes))
    }

    pub(super) fn finish_to_vec(self) -> exn::Result<(Vec<u8>, u64, u64), IoError> {
        let sink = self.encoder.finish()?;
        let TextOutput::Memory(buf) = sink.output else {
            unreachable!("memory text output")
        };
        Ok((buf, self.rows_written, sink.bytes))
    }
}

pub(super) fn empty_text_encode_report(
    rows_written: u64,
    bytes_written: u64,
) -> ParquetEncodeReport {
    ParquetEncodeReport {
        profile: EncoderProfile::Balanced,
        chosen_row_group_rows: 0,
        sample_rows_analyzed: 0,
        rows_written,
        uncompressed_estimate_bytes: bytes_written,
        bytes_written,
        compression_ratio: 1.0,
        encode_time_ms: 0.0,
        throughput_mb_s: 0.0,
        columns: Vec::new(),
        column_profiles: Vec::new(),
    }
}

fn write_json_escaped_str(out: &mut Vec<u8>, s: &str) {
    out.push(b'"');
    for b in s.bytes() {
        match b {
            b'"' => out.extend_from_slice(b"\\\""),
            b'\\' => out.extend_from_slice(b"\\\\"),
            b'\n' => out.extend_from_slice(b"\\n"),
            b'\r' => out.extend_from_slice(b"\\r"),
            b'\t' => out.extend_from_slice(b"\\t"),
            0x08 => out.extend_from_slice(b"\\b"),
            0x0c => out.extend_from_slice(b"\\f"),
            0x00..=0x1f => {
                let hex = format!("\\u{b:04x}");
                out.extend_from_slice(hex.as_bytes());
            }
            _ => out.push(b),
        }
    }
    out.push(b'"');
}

fn write_scalar_as_json(out: &mut Vec<u8>, sv: &ScalarValue) {
    match sv {
        ScalarValue::Null(_) => out.extend_from_slice(b"null"),
        ScalarValue::Boolean(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        ScalarValue::Int32(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::Int8(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::Int16(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::UInt8(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::UInt16(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::UInt32(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::UInt64(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::Int64(v) => out.extend_from_slice(v.to_string().as_bytes()),
        // JSON has no spelling for NaN or an infinity.
        ScalarValue::Float32(v) if !v.is_finite() => out.extend_from_slice(b"null"),
        ScalarValue::Float64(v) if !v.is_finite() => out.extend_from_slice(b"null"),
        ScalarValue::Float32(v) => write_float(out, v),
        ScalarValue::Float64(v) => write_float(out, v),
        ScalarValue::Decimal128(..) => out.extend_from_slice(sv.to_string().as_bytes()),
        ScalarValue::Utf8(s) => write_json_escaped_str(out, s),
        ScalarValue::Binary(_) => write_json_escaped_str(out, &sv.to_string()),
        ScalarValue::Date32(days) => {
            let (y, m, d) = goose_ir::civil_from_days(*days);
            let s = format!("\"{y:04}-{m:02}-{d:02}\"");
            out.extend_from_slice(s.as_bytes());
        }
        ScalarValue::TimestampMicros(us) => {
            write_json_escaped_str(out, &goose_ir::format_timestamp_micros(*us))
        }
        // Emit Variant natively as unescaped nested JSON (never double-escaped as a string).
        ScalarValue::Variant(v) => out.extend_from_slice(v.to_json_string().as_bytes()),
        _ => write_json_escaped_str(out, &sv.to_string()),
    }
}

/// Write the shortest round-trip spelling with a fraction or an exponent (`1.0`,
/// `-0.0`, `1e300`, `5e-324`), so a reader infers a float again and the digits of an
/// extreme magnitude stay short enough for every JSON number parser.
fn write_float(out: &mut Vec<u8>, value: &impl std::fmt::Debug) {
    out.extend_from_slice(format!("{value:?}").as_bytes());
}

/// Unquoted empty text and `null` read back as NULL, so quote them to keep strings.
fn write_csv_cell(out: &mut Vec<u8>, s: &str, csv: CsvSinkOptions) {
    let needs_quotes = s.is_empty()
        || s.eq_ignore_ascii_case("null")
        || s.bytes()
            .any(|b| b == csv.delimiter || b == csv.quote || b == b'\n' || b == b'\r');
    if !needs_quotes {
        out.extend_from_slice(s.as_bytes());
        return;
    }
    out.push(csv.quote);
    for b in s.bytes() {
        if b == csv.quote {
            out.push(csv.quote);
            out.push(csv.quote);
        } else {
            out.push(b);
        }
    }
    out.push(csv.quote);
}

fn write_scalar_as_csv(out: &mut Vec<u8>, sv: &ScalarValue, csv: CsvSinkOptions) {
    match sv {
        ScalarValue::Null(_) => {}
        ScalarValue::Boolean(b) => out.extend_from_slice(if *b { b"true" } else { b"false" }),
        ScalarValue::Int32(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::Int8(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::Int16(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::UInt8(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::UInt16(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::UInt32(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::UInt64(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::Int64(v) => out.extend_from_slice(v.to_string().as_bytes()),
        ScalarValue::Float32(v) => write_float(out, v),
        ScalarValue::Float64(v) => write_float(out, v),
        ScalarValue::Decimal128(..) => out.extend_from_slice(sv.to_string().as_bytes()),
        ScalarValue::Utf8(s) => write_csv_cell(out, s, csv),
        ScalarValue::Binary(_) => write_csv_cell(out, &sv.to_string(), csv),
        ScalarValue::Date32(days) => {
            let (y, m, d) = goose_ir::civil_from_days(*days);
            let s = format!("{y:04}-{m:02}-{d:02}");
            out.extend_from_slice(s.as_bytes());
        }
        ScalarValue::TimestampMicros(us) => {
            out.extend_from_slice(goose_ir::format_timestamp_micros(*us).as_bytes())
        }
        ScalarValue::Variant(v) => {
            let raw = v.to_json_string();
            write_csv_cell(out, &raw, csv);
        }
        _ => write_csv_cell(out, &sv.to_string(), csv),
    }
}
