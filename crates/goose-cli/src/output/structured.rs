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

//! CSV, TSV, and JSONL structured result writers.

use std::collections::HashSet;
use std::io;
use std::io::Write;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;

use crate::cli::OutputFormat;
use crate::output::RenderOptions;
use crate::output::cell::Cell;
use crate::output::cell::cell;
use crate::output::cell::cell_text;
use crate::output::cell::format_number_or_date;
use crate::output::cell::rows;
use crate::output::validate_batch_widths;

fn write_csv_cell(out: &mut dyn Write, s: &str) -> io::Result<()> {
    if !s.is_empty() && !s.bytes().any(|b| matches!(b, b',' | b'"' | b'\r' | b'\n')) {
        return out.write_all(s.as_bytes());
    }
    out.write_all(b"\"")?;
    for (i, part) in s.split('"').enumerate() {
        if i != 0 {
            out.write_all(b"\"\"")?;
        }
        out.write_all(part.as_bytes())?;
    }
    out.write_all(b"\"")
}

fn write_delimited_cell(out: &mut dyn Write, text: &str, format: OutputFormat) -> io::Result<()> {
    if format == OutputFormat::Csv {
        return write_csv_cell(out, text);
    }
    let mut start = 0;
    for (index, byte) in text.bytes().enumerate() {
        let escaped: &[u8] = match byte {
            b'\t' => b"\\t",
            b'\r' => b"\\r",
            b'\n' => b"\\n",
            b'\\' => b"\\\\",
            _ => continue,
        };
        out.write_all(&text.as_bytes()[start..index])?;
        out.write_all(escaped)?;
        start = index + 1;
    }
    out.write_all(&text.as_bytes()[start..])
}

fn delimiter(format: OutputFormat) -> &'static [u8] {
    if format == OutputFormat::Tsv {
        b"\t"
    } else {
        b","
    }
}

pub(crate) fn print_delimited(
    out: &mut dyn Write,
    schema: &Schema,
    batches: &[RowVector],
    options: &RenderOptions,
) -> io::Result<()> {
    if options.headers {
        for (i, field) in schema.fields.iter().enumerate() {
            if i > 0 {
                out.write_all(delimiter(options.format))?;
            }
            write_delimited_cell(out, &field.name, options.format)?;
        }
        out.write_all(b"\n")?;
    }
    let mut scratch = String::new();
    for batch in batches {
        for row in rows(batch) {
            for (i, col) in batch.columns.iter().enumerate() {
                if i > 0 {
                    out.write_all(delimiter(options.format))?;
                }
                let value = cell(col, row);
                if matches!(value, Cell::Null) && options.delimited_null().is_empty() {
                    continue;
                }
                write_delimited_cell(
                    out,
                    cell_text(value, &mut scratch, options.delimited_null()),
                    options.format,
                )?;
            }
            out.write_all(b"\n")?;
        }
    }
    Ok(())
}

fn write_json_cell(out: &mut dyn Write, value: Cell<'_>, scratch: &mut String) -> io::Result<()> {
    fn json_float(out: &mut dyn Write, v: f64) -> io::Result<()> {
        if v.is_finite() {
            serde_json::to_writer(out, &v)?;
        } else if v.is_nan() {
            out.write_all(b"\"NaN\"")?;
        } else if v.is_sign_negative() {
            out.write_all(b"\"-Infinity\"")?;
        } else {
            out.write_all(b"\"Infinity\"")?;
        }
        Ok(())
    }
    match value {
        Cell::Text(text) => serde_json::to_writer(out, text)?,
        Cell::Variant(value) => {
            scratch.clear();
            value.write_json(scratch);
            out.write_all(scratch.as_bytes())?;
        }
        Cell::Null => out.write_all(b"null")?,
        Cell::Value(value) => match value {
            ScalarValue::Boolean(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Int32(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Int8(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Int16(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::UInt8(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::UInt16(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::UInt32(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::UInt64(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Binary(_) => serde_json::to_writer(out, &value.to_string())?,
            ScalarValue::Int64(v) => serde_json::to_writer(out, &v)?,
            ScalarValue::Float32(v) => json_float(out, f64::from(v))?,
            ScalarValue::Float64(v) => json_float(out, v)?,
            ScalarValue::Date32(_)
            | ScalarValue::TimestampMicros(_)
            | ScalarValue::Decimal128(..) => {
                scratch.clear();
                format_number_or_date(&value, scratch);
                serde_json::to_writer(out, scratch)?;
            }
            _ => unreachable!("cell borrows variable-length values"),
        },
    }
    Ok(())
}

fn jsonl_column_names(schema: &Schema) -> Vec<String> {
    let mut reserved: HashSet<String> = schema.fields.iter().map(|f| f.name.clone()).collect();
    let mut seen: HashSet<&str> = HashSet::with_capacity(schema.fields.len());
    let mut names = Vec::with_capacity(schema.fields.len());
    for field in &schema.fields {
        if seen.insert(field.name.as_str()) {
            names.push(field.name.clone());
            continue;
        }
        let mut suffix = 1usize;
        let unique = loop {
            let candidate = format!("{}_{suffix}", field.name);
            if reserved.insert(candidate.clone()) {
                break candidate;
            }
            suffix += 1;
        };
        names.push(unique);
    }
    names
}

pub(crate) fn print_jsonl(
    out: &mut dyn Write,
    schema: &Schema,
    batches: &[RowVector],
) -> io::Result<()> {
    validate_batch_widths(schema, batches)?;
    let names = jsonl_column_names(schema);
    let mut scratch = String::new();
    for batch in batches {
        for row in rows(batch) {
            out.write_all(b"{")?;
            for (col, name) in names.iter().enumerate() {
                if col > 0 {
                    out.write_all(b",")?;
                }
                serde_json::to_writer(&mut *out, name)?;
                out.write_all(b":")?;
                write_json_cell(out, cell(&batch.columns[col], row), &mut scratch)?;
            }
            out.write_all(b"}\n")?;
        }
    }
    Ok(())
}
