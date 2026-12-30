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

//! Streaming CSV, TSV, JSON, and JSONL batch materialization for `goose copy`.

use std::io;
use std::io::Write;
use std::path::Path;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::cli::CopyFormat;
use crate::copy::plan::CopyTextFormatOptions;
use crate::error::CliError;

pub(crate) fn write_batches_to_local_text_file(
    dst_path: &Path,
    schema: &Schema,
    batches: &[RowVector],
    format: CopyFormat,
    text_opts: CopyTextFormatOptions,
    overwrite: bool,
) -> exn::Result<(), CliError> {
    let parent = dst_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let temp = tempfile::Builder::new()
        .prefix(".goose-copy-")
        .tempfile_in(parent)
        .map_err(crate::repl::output_error)?;
    {
        let mut writer = io::BufWriter::with_capacity(64 * 1024, temp.as_file());
        write_batches_as_text(&mut writer, schema, batches, format, text_opts)?;
        writer.flush().map_err(CliError::from_output)?;
    }
    if overwrite {
        temp.persist(dst_path)
            .map_err(|e| CliError::from_output(e.error))?;
    } else {
        temp.persist_noclobber(dst_path)
            .map_err(|e| CliError::from_output(e.error))?;
    }
    Ok(())
}

pub(crate) fn write_batches_as_text(
    out: &mut dyn Write,
    schema: &Schema,
    batches: &[RowVector],
    format: CopyFormat,
    text_opts: CopyTextFormatOptions,
) -> exn::Result<(), CliError> {
    match format {
        CopyFormat::Jsonl => {
            crate::output::print_jsonl(out, schema, batches).map_err(CliError::from_output)?;
            Ok(())
        }
        CopyFormat::Json => {
            out.write_all(b"[").map_err(CliError::from_output)?;
            let mut first = true;
            for batch in batches {
                let batch = batch.compact();
                for row_idx in 0..batch.num_rows {
                    if first {
                        out.write_all(b"\n").map_err(CliError::from_output)?;
                        first = false;
                    } else {
                        out.write_all(b",\n").map_err(CliError::from_output)?;
                    }
                    let row = batch.get_row(row_idx);
                    write_json_row(out, schema, &row).map_err(CliError::from_output)?;
                }
            }
            if !first {
                out.write_all(b"\n").map_err(CliError::from_output)?;
            }
            out.write_all(b"]\n").map_err(CliError::from_output)?;
            Ok(())
        }
        CopyFormat::Csv | CopyFormat::Tsv => {
            let delim = text_opts.effective_delimiter(format);
            if text_opts.include_headers {
                for (i, field) in schema.fields.iter().enumerate() {
                    if i > 0 {
                        out.write_all(&[delim]).map_err(CliError::from_output)?;
                    }
                    write_delimited_field(out, &field.name, delim)
                        .map_err(CliError::from_output)?;
                }
                out.write_all(b"\n").map_err(CliError::from_output)?;
            }
            for batch in batches {
                write_delimited_batch(out, batch, delim).map_err(CliError::from_output)?;
            }
            Ok(())
        }
        CopyFormat::Parquet | CopyFormat::Goose => unreachable!("handled as binary"),
    }
}

pub(crate) fn stream_text_stdout(
    out: &mut dyn Write,
    schema: &Schema,
    stream: &mut goose_dataframe::QueryStream,
    format: CopyFormat,
    text_opts: CopyTextFormatOptions,
) -> exn::Result<(), CliError> {
    match format {
        CopyFormat::Jsonl => {
            while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                crate::output::print_jsonl(out, schema, &[batch]).map_err(CliError::from_output)?;
            }
            Ok(())
        }
        CopyFormat::Json => {
            out.write_all(b"[").map_err(CliError::from_output)?;
            let mut first = true;
            while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                let batch = batch.compact();
                for row_idx in 0..batch.num_rows {
                    if first {
                        out.write_all(b"\n").map_err(CliError::from_output)?;
                        first = false;
                    } else {
                        out.write_all(b",\n").map_err(CliError::from_output)?;
                    }
                    let row = batch.get_row(row_idx);
                    write_json_row(out, schema, &row).map_err(CliError::from_output)?;
                }
            }
            if !first {
                out.write_all(b"\n").map_err(CliError::from_output)?;
            }
            out.write_all(b"]\n").map_err(CliError::from_output)?;
            Ok(())
        }
        CopyFormat::Csv | CopyFormat::Tsv => {
            let delim = text_opts.effective_delimiter(format);
            if text_opts.include_headers {
                for (i, field) in schema.fields.iter().enumerate() {
                    if i > 0 {
                        out.write_all(&[delim]).map_err(CliError::from_output)?;
                    }
                    write_delimited_field(out, &field.name, delim)
                        .map_err(CliError::from_output)?;
                }
                out.write_all(b"\n").map_err(CliError::from_output)?;
            }
            while let Some(batch) = stream.next_batch().map_err(CliError::from_dataframe)? {
                write_delimited_batch(out, &batch, delim).map_err(CliError::from_output)?;
            }
            Ok(())
        }
        CopyFormat::Parquet | CopyFormat::Goose => unreachable!("handled as binary"),
    }
}

fn write_json_row(out: &mut dyn Write, schema: &Schema, row: &[ScalarValue]) -> io::Result<()> {
    let mut map = serde_json::Map::with_capacity(schema.fields.len());
    for (field, cell) in schema.fields.iter().zip(row) {
        map.insert(field.name.clone(), goose_control::scalar_to_json(cell));
    }
    serde_json::to_writer(out, &serde_json::Value::Object(map)).map_err(io::Error::other)
}

fn write_delimited_batch(out: &mut dyn Write, batch: &RowVector, delim: u8) -> io::Result<()> {
    let batch = batch.compact();
    for row_idx in 0..batch.num_rows {
        let row = batch.get_row(row_idx);
        for (i, cell) in row.iter().enumerate() {
            if i > 0 {
                out.write_all(&[delim])?;
            }
            if cell.is_null() {
                continue;
            }
            let text = match cell {
                ScalarValue::Utf8(s) => s.clone(),
                other => other.to_string(),
            };
            write_delimited_field(out, &text, delim)?;
        }
        out.write_all(b"\n")?;
    }
    Ok(())
}

fn write_delimited_field(out: &mut dyn Write, text: &str, delim: u8) -> io::Result<()> {
    if !text.is_empty()
        && !text.eq_ignore_ascii_case("null")
        && !text
            .bytes()
            .any(|b| b == delim || matches!(b, b'"' | b'\r' | b'\n'))
    {
        return out.write_all(text.as_bytes());
    }
    out.write_all(b"\"")?;
    for (i, part) in text.split('"').enumerate() {
        if i != 0 {
            out.write_all(b"\"\"")?;
        }
        out.write_all(part.as_bytes())?;
    }
    out.write_all(b"\"")
}
