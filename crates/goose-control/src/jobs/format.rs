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

use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Write;

use serde_json::Value;

use crate::jobs::PageError;
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Arrow,
    Json,
    Ndjson,
    Csv,
    Tsv,
}
impl Format {
    pub(crate) fn media(self) -> &'static str {
        match self {
            Self::Arrow => "application/vnd.apache.arrow.stream",
            Self::Json => "application/json",
            Self::Ndjson => "application/x-ndjson",
            Self::Csv => "text/csv",
            Self::Tsv => "text/tab-separated-values",
        }
    }
    pub(crate) fn accept_ranges(header: &str) -> Vec<(String, u16, usize)> {
        header
            .split(',')
            .enumerate()
            .filter_map(|(i, v)| {
                let mut parts = v.trim().split(';');
                let mime = parts.next()?.trim().to_ascii_lowercase();
                let mut quality = 1.;
                for p in parts {
                    if let Some((k, v)) = p.trim().split_once('=')
                        && k.eq_ignore_ascii_case("q")
                    {
                        quality = v.parse::<f32>().ok()?;
                    }
                }
                (0.0..=1.)
                    .contains(&quality)
                    .then_some((mime, (quality * 1000.).round() as u16, i))
            })
            .collect()
    }

    pub(crate) fn preference(
        ranges: &[(String, u16, usize)],
        media: &str,
    ) -> Option<(u8, u16, usize)> {
        let group = media.split_once('/')?.0;
        ranges
            .iter()
            .filter_map(|(mime, q, i)| {
                let score = if mime == media {
                    2
                } else if mime.strip_suffix("/*") == Some(group) {
                    1
                } else if mime == "*/*" {
                    0
                } else {
                    return None;
                };
                Some((score, *q, usize::MAX - i))
            })
            .max()
    }

    pub(crate) fn negotiate(header: Option<&String>) -> Option<Self> {
        let Some(header) = header else {
            return Some(Self::Arrow);
        };
        let ranges = Self::accept_ranges(header);
        [Self::Arrow, Self::Json, Self::Ndjson, Self::Csv, Self::Tsv]
            .into_iter()
            .filter_map(|f| {
                let media = f.media();
                let (specificity, quality, order) = Self::preference(&ranges, media)?;
                (quality > 0).then_some(((quality, specificity, order), f))
            })
            .reduce(|a, b| if b.0 > a.0 { b } else { a })
            .map(|(_, f)| f)
    }
}
/// The result schema as an HTTP header value, or `None` when it is too large for one. Negotiated
/// clients (`first_line_schema == true`) switch to the first NDJSON line above `8 KiB` so total
/// response headers stay safely below common `16 KiB` client limits (e.g. Node/undici), while
/// un-negotiated legacy clients retain the `64 KiB` header cap.
pub(crate) fn schema_header(fields: &[crate::FieldDto], first_line_schema: bool) -> Option<String> {
    let max_bytes: usize = if first_line_schema {
        8 * 1024
    } else {
        64 * 1024
    };
    let raw = serde_json::to_string(fields).ok()?;
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii() && !ch.is_ascii_control() {
            out.push(ch);
        } else {
            let mut buf = [0u16; 2];
            for unit in ch.encode_utf16(&mut buf) {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{unit:04x}");
            }
        }
        if out.len() > max_bytes {
            return None;
        }
    }
    Some(out)
}

fn io_error(e: impl std::fmt::Display) -> PageError {
    PageError::Io(e.to_string())
}
fn delimited(
    out: &mut impl Write,
    values: impl Iterator<Item = Option<String>>,
    delimiter: u8,
) -> std::io::Result<()> {
    for (i, s) in values.enumerate() {
        if i != 0 {
            out.write_all(&[delimiter])?;
        }
        let Some(s) = s else { continue };
        if s.is_empty()
            || s.eq_ignore_ascii_case("null")
            || s.bytes()
                .any(|b| b == delimiter || matches!(b, b'"' | b'\r' | b'\n'))
        {
            write!(out, "\"{}\"", s.replace('"', "\"\""))?;
        } else {
            out.write_all(s.as_bytes())?;
        }
    }
    out.write_all(b"\r\n")
}
fn ndjson_keys(schema: &goose_ir::Schema) -> Vec<String> {
    let reserved: HashSet<&str> = schema
        .fields
        .iter()
        .map(|field| field.name.as_str())
        .collect();
    let mut suffixes = HashMap::new();
    let mut keys = Vec::with_capacity(schema.len());
    for field in &schema.fields {
        let name = field.name.as_str();
        let suffix = suffixes.entry(name).or_insert(1usize);
        if *suffix == 1 {
            keys.push(name.to_owned());
            *suffix = 2;
            continue;
        }
        loop {
            let key = format!("{name}_{suffix}");
            *suffix += 1;
            if !reserved.contains(key.as_str()) {
                keys.push(key);
                break;
            }
        }
    }
    keys
}

pub(crate) struct JsonWindow {
    pub(crate) index: usize,
    pub(crate) count: usize,
    pub(crate) rows: usize,
    pub(crate) next: Option<(usize, Value)>,
}

pub(crate) enum Encoder<W: Write> {
    Arrow(Box<goose_io::arrow_ipc::ArrowIpcStreamWriter<W>>),
    Text {
        out: std::io::BufWriter<W>,
        format: Format,
        json_wrapped: bool,
        delimiter: u8,
        keys: Vec<String>,
        first: bool,
    },
}

impl<W: Write> Encoder<W> {
    pub(crate) fn new(
        writer: W,
        schema: &goose_ir::Schema,
        format: Format,
        window: Option<JsonWindow>,
    ) -> Result<Self, PageError> {
        if format == Format::Arrow {
            return Ok(Self::Arrow(Box::new(
                goose_io::arrow_ipc::ArrowIpcStreamWriter::new(writer, schema)?,
            )));
        }
        let mut out = std::io::BufWriter::with_capacity(32768, writer);
        let delimiter = if format == Format::Tsv { b'\t' } else { b',' };
        let json_wrapped = if let Some(w) = window.filter(|_| format == Format::Json) {
            write!(
                out,
                "{{\"chunk_index\":{},\"chunk_count\":{},\"row_count\":{}",
                w.index, w.count, w.rows
            )
            .map_err(io_error)?;
            if let Some((offset, next)) = w.next {
                write!(
                    out,
                    ",\"has_more\":true,\"next_offset\":{offset},\"next\":{next}"
                )
                .map_err(io_error)?;
            } else {
                out.write_all(b",\"has_more\":false,\"next_offset\":null")
                    .map_err(io_error)?;
            }
            out.write_all(b",\"rows\":[").map_err(io_error)?;
            true
        } else {
            if format == Format::Json {
                out.write_all(b"[").map_err(io_error)?;
            }
            false
        };
        if matches!(format, Format::Csv | Format::Tsv) {
            delimited(
                &mut out,
                schema.fields.iter().map(|f| Some(f.name.clone())),
                delimiter,
            )
            .map_err(io_error)?;
        }
        let keys = if format == Format::Ndjson {
            ndjson_keys(schema)
        } else {
            Vec::new()
        };
        Ok(Self::Text {
            out,
            format,
            json_wrapped,
            delimiter,
            keys,
            first: true,
        })
    }

    /// Writes the schema as a line of its own, before any row.
    pub(crate) fn schema_line(&mut self, fields: &[crate::FieldDto]) -> Result<(), PageError> {
        let Self::Text { out, .. } = self else {
            return Ok(());
        };
        serde_json::to_writer(
            &mut *out,
            &serde_json::json!({ "__goose_schema__": fields }),
        )
        .map_err(io_error)?;
        out.write_all(b"\n").map_err(io_error)
    }

    pub(crate) fn push(&mut self, batch: &goose_vector::RowVector) -> Result<(), PageError> {
        let Self::Text {
            out,
            format,
            delimiter,
            keys,
            first,
            ..
        } = self
        else {
            if let Self::Arrow(ipc) = self {
                ipc.write_batch(batch)?;
            }
            return Ok(());
        };
        let delimiter = *delimiter;
        let mut out = out;
        let batch = batch.compact();
        for i in 0..batch.num_rows {
            let row = batch
                .get_row(i)
                .iter()
                .map(crate::jobs::lossless_value)
                .collect::<Vec<_>>();
            match format {
                Format::Arrow => unreachable!(),
                Format::Json => {
                    if !*first {
                        out.write_all(b",").map_err(io_error)?;
                    }
                    *first = false;
                    serde_json::to_writer(&mut out, &row).map_err(io_error)?;
                }
                Format::Ndjson => {
                    use serde::ser::SerializeMap;
                    use serde::ser::Serializer;
                    let mut serializer = serde_json::Serializer::new(&mut out);
                    let mut object = serializer
                        .serialize_map(Some(keys.len()))
                        .map_err(io_error)?;
                    for (key, v) in keys.iter().zip(row) {
                        object.serialize_entry(key, &v).map_err(io_error)?;
                    }
                    object.end().map_err(io_error)?;
                    out.write_all(b"\n").map_err(io_error)?;
                }
                Format::Csv | Format::Tsv => delimited(
                    &mut out,
                    row.into_iter().map(|v| match v {
                        Value::Null => None,
                        Value::String(s) => Some(s),
                        v => Some(v.to_string()),
                    }),
                    delimiter,
                )
                .map_err(io_error)?,
            }
        }
        out.flush().map_err(io_error)
    }

    pub(crate) fn finish(self) -> Result<(), PageError> {
        match self {
            Self::Arrow(ipc) => ipc.finish()?.flush().map_err(io_error),
            Self::Text {
                mut out,
                format,
                json_wrapped,
                ..
            } => {
                if format == Format::Json {
                    out.write_all(if json_wrapped { b"]}" } else { b"]" })
                        .map_err(io_error)?;
                }
                out.flush().map_err(io_error)
            }
        }
    }
}

/// Encodes `batches` as a bare JSON row array without an outer envelope for format unit tests.
#[cfg(feature = "test-utils")]
pub fn encode_json_unwrapped_for_test(
    schema: &goose_ir::Schema,
    batches: &[goose_vector::RowVector],
) -> Result<Vec<u8>, PageError> {
    let mut out = Vec::new();
    let mut encoder = Encoder::new(&mut out, schema, Format::Json, None)?;
    for batch in batches {
        encoder.push(batch)?;
    }
    encoder.finish()?;
    Ok(out)
}
