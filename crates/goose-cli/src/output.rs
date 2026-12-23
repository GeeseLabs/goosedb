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

//! Buffered result formatting for local and remote SQL commands.

use std::collections::HashSet;
use std::collections::VecDeque;
use std::fmt::Write as _;
use std::io;
use std::io::Write;

use goose_control::ProfileNodeDto;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::display::TreePrefix;
use goose_ir::variant::VariantRef;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use serde_json::json;
use unicode_width::UnicodeWidthChar as _;
use unicode_width::UnicodeWidthStr as _;

use crate::cli::OutputFormat;

fn scaled_count(value: u64, base: u64, units: &[&str]) -> String {
    let mut divisor = 1;
    let mut unit = units[0];
    for next in &units[1..] {
        if value / divisor < base {
            break;
        }
        divisor *= base;
        unit = next;
    }
    if divisor == 1 {
        format!("{value}{unit}")
    } else {
        format!("{:.1}{unit}", value as f64 / divisor as f64)
    }
}

pub(crate) fn bytes(value: u64) -> String {
    scaled_count(
        value,
        1024,
        &[" B", " KiB", " MiB", " GiB", " TiB", " PiB", " EiB"],
    )
}

pub(crate) fn memory_limit(limit: Option<usize>) -> String {
    limit.map_or_else(|| "unlimited".to_owned(), |n| bytes(n as u64))
}

pub const DEFAULT_AGENT_MAX_ROWS: usize = 50;

#[derive(Clone)]
pub struct RenderOptions {
    pub(crate) no_sql: bool,
    pub(crate) drafts: Option<std::path::PathBuf>,
    pub(crate) profile_export: Option<std::path::PathBuf>,
    pub format: OutputFormat,
    pub agent_mode: bool,
    pub agent_table: bool,
    pub(crate) max_rows: usize,
    pub(crate) max_rows_explicit: bool,
    pub max_width: usize,
    pub max_col_width: Option<usize>,
    pub headers: bool,
    pub show_types: bool,
    pub expanded: crate::config::ExpandedMode,
    pub float_digits: Option<usize>,
    pub terminal: bool,
    pub(crate) color: bool,
    pub null_value: Option<String>,
    pub table_pattern: Option<String>,
}

impl RenderOptions {
    pub(crate) fn export_artifacts(
        &self,
        result: &QueryOutput,
        sql: &str,
        enabled: bool,
    ) -> io::Result<()> {
        self.render_and_export(result, sql, enabled, None)
    }

    pub(crate) fn render_and_export(
        &self,
        result: &QueryOutput,
        sql: &str,
        enabled: bool,
        output: Option<(&mut dyn Write, bool)>,
    ) -> io::Result<()> {
        let drafts = self
            .drafts
            .as_deref()
            .filter(|_| !result.schema.fields.is_empty());
        let refusal = if drafts.is_some() {
            validate_batch_widths(&result.schema, &result.batches)?;
            crate::drilldown::check_result(sql, result).err()
        } else {
            None
        };
        if let Some((out, explain)) = output {
            // Do not advertise a scratch ID for a filtered result.
            let filtered;
            let options = if refusal.is_some() {
                filtered = Self {
                    drafts: None,
                    ..self.clone()
                };
                &filtered
            } else {
                self
            };
            render_sql_output(
                result,
                options,
                explain,
                enabled,
                out,
                &mut io::stderr().lock(),
            )?;
            out.flush()?;
        }
        if let Some(error) = refusal {
            writeln!(
                io::stderr().lock(),
                "warning: scratch result skipped: {error}"
            )?;
        } else if let Some(dir) = drafts {
            crate::drilldown::save(dir, result)?;
            if self.format != OutputFormat::Agent {
                writeln!(io::stderr().lock(), "scratch: {}.goose", result.query_id)?;
            }
        }
        if let Some(path) = self.profile_export.as_deref().filter(|_| enabled) {
            crate::profile::export::operator_report(path, result, sql, self.no_sql)?;
            if self.format != OutputFormat::Agent {
                writeln!(
                    io::stderr().lock(),
                    "Exported profile report: {}",
                    path.display()
                )?;
            }
        }
        Ok(())
    }

    pub fn new(format: OutputFormat) -> Self {
        Self {
            drafts: None,
            profile_export: None,
            no_sql: false,
            format,
            agent_mode: false,
            agent_table: false,
            max_rows: 0,
            max_rows_explicit: false,
            max_width: 0,
            max_col_width: None,
            headers: true,
            show_types: true,
            expanded: crate::config::ExpandedMode::Off,
            float_digits: None,
            terminal: false,
            color: true,
            null_value: None,
            table_pattern: None,
        }
    }

    pub(crate) fn human_null(&self) -> &str {
        self.null_value.as_deref().unwrap_or("NULL")
    }

    pub(crate) fn delimited_null(&self) -> &str {
        self.null_value.as_deref().unwrap_or("")
    }
}

pub struct HumanRows<'a> {
    batches: &'a [RowVector],
    limit: usize,
    head: Vec<Vec<Option<String>>>,
    tail: VecDeque<Vec<Option<String>>>,
    total: usize,
}

impl<'a> HumanRows<'a> {
    pub fn new(limit: usize) -> Self {
        Self {
            batches: &[],
            limit,
            head: Vec::new(),
            tail: VecDeque::new(),
            total: 0,
        }
    }

    #[doc(hidden)]
    #[cfg(feature = "test-utils")]
    pub fn push(&mut self, row: impl FnOnce() -> Vec<Option<String>>) {
        self.total += 1;
        if self.limit == 0 || self.head.len() < self.limit.div_ceil(2) {
            self.head.push(row());
        } else {
            let tail_limit = self.limit / 2;
            if tail_limit == 0 {
                return;
            }
            if self.tail.len() == tail_limit {
                self.tail.pop_front();
            }
            self.tail.push_back(row());
        }
    }

    fn from_batches(batches: &'a [RowVector], limit: usize) -> Self {
        let total = batches.iter().map(RowVector::active_rows).sum();
        Self {
            batches,
            total,
            ..Self::new(limit)
        }
    }

    fn shown(&self) -> usize {
        if self.limit == 0 {
            self.total
        } else {
            self.total.min(self.limit)
        }
    }

    fn display(&self) -> impl Iterator<Item = Option<HumanRow<'_>>> {
        let shown = self.shown();
        let elided = shown < self.total;
        let (local_head, local_tail) = if self.batches.is_empty() {
            (0, 0)
        } else if elided {
            (shown.div_ceil(2), shown / 2)
        } else {
            (shown, 0)
        };
        let local = || {
            self.batches
                .iter()
                .flat_map(|batch| rows(batch).map(move |row| Some(HumanRow::Local(batch, row))))
        };
        self.head
            .iter()
            .map(|row| Some(HumanRow::Remote(row)))
            .chain(local().take(local_head))
            .chain(elided.then_some(None))
            .chain(self.tail.iter().map(|row| Some(HumanRow::Remote(row))))
            .chain(local().skip(self.total - local_tail).take(local_tail))
    }
}

enum HumanRow<'a> {
    Local(&'a RowVector, usize),
    Remote(&'a [Option<String>]),
}

impl HumanRow<'_> {
    fn cell(&self, index: usize) -> Cell<'_> {
        match self {
            Self::Local(batch, row) => cell(&batch.columns[index], *row),
            Self::Remote(row) => row
                .get(index)
                .and_then(Option::as_deref)
                .map_or(Cell::Null, Cell::Text),
        }
    }
}

pub(crate) fn stdout_line(
    args: std::fmt::Arguments<'_>,
) -> exn::Result<(), crate::error::CliError> {
    let mut out = io::stdout().lock();
    writeln!(out, "{args}").map_err(crate::repl::output_error)?;
    out.flush().map_err(crate::repl::output_error)?;
    Ok(())
}

pub(crate) fn stderr_line(
    args: std::fmt::Arguments<'_>,
) -> exn::Result<(), crate::error::CliError> {
    let mut err = io::stderr().lock();
    writeln!(err, "{args}").map_err(crate::repl::output_error)?;
    err.flush().map_err(crate::repl::output_error)?;
    Ok(())
}

enum Cell<'a> {
    Value(ScalarValue),
    Text(&'a str),
    Variant(VariantRef<'a>),
    Null,
}

fn cell(vector: &Vector, row: usize) -> Cell<'_> {
    match vector.decoded_row(row) {
        None => Cell::Null,
        Some(goose_vector::DecodedRow::Constant(value)) => match value {
            ScalarValue::Utf8(text) => Cell::Text(text),
            ScalarValue::Variant(value) => Cell::Variant(value.as_ref()),
            ScalarValue::Null(_) => Cell::Null,
            value => Cell::Value(value.clone()),
        },
        Some(goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, r)) => {
            Cell::Text(views[r].as_str(buffers))
        }
        Some(goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, r)) => {
            Cell::Variant(slices[r].as_variant(arena.as_slice()))
        }
        Some(goose_vector::DecodedRow::Flat(flat, r)) => Cell::Value(flat.get_scalar(r)),
    }
}

fn rows(batch: &RowVector) -> impl Iterator<Item = usize> + '_ {
    (0..batch.num_rows).filter(|&row| {
        batch
            .selection
            .as_ref()
            .is_none_or(|mask| mask.is_selected(row))
    })
}

fn format_number_or_date(value: &ScalarValue, scratch: &mut String) {
    match value {
        ScalarValue::Date32(days) => {
            let (year, month, day) = goose_ir::civil_from_days(*days);
            write!(scratch, "{year:04}-{month:02}-{day:02}").expect("write to String");
        }
        ScalarValue::Decimal128(value, _, scale) => {
            if *value < 0 {
                scratch.push('-');
            }
            let n = value.unsigned_abs();
            if *scale <= 0 {
                write!(scratch, "{n}").expect("write to String");
                scratch.extend(std::iter::repeat_n('0', usize::from(scale.unsigned_abs())));
            } else {
                let scale = *scale as usize;
                let base = 10u128.pow(scale as u32);
                write!(scratch, "{}.{:0scale$}", n / base, n % base).expect("write to String");
            }
        }
        value => write!(scratch, "{value}").expect("write to String"),
    }
}

fn cell_text<'a>(value: Cell<'a>, scratch: &'a mut String, null: &'a str) -> &'a str {
    scratch.clear();
    match value {
        Cell::Text(text) => text,
        Cell::Null => null,
        Cell::Variant(value) => {
            value.write_json(scratch);
            scratch
        }
        Cell::Value(value) => {
            format_number_or_date(&value, scratch);
            scratch
        }
    }
}

fn cell_text_human<'a>(
    value: Cell<'a>,
    scratch: &'a mut String,
    null: &'a str,
    float_digits: Option<usize>,
) -> &'a str {
    if let Some(digits) = float_digits {
        match &value {
            Cell::Value(ScalarValue::Float32(v)) if v.is_finite() => {
                scratch.clear();
                write!(scratch, "{v:.digits$}").expect("write to String");
                return scratch;
            }
            Cell::Value(ScalarValue::Float64(v)) if v.is_finite() => {
                scratch.clear();
                write!(scratch, "{v:.digits$}").expect("write to String");
                return scratch;
            }
            _ => {}
        }
    }
    cell_text(value, scratch, null)
}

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

pub(crate) fn write_delimited_cell(
    out: &mut dyn Write,
    text: &str,
    format: OutputFormat,
) -> io::Result<()> {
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

pub(crate) fn delimiter(format: OutputFormat) -> &'static [u8] {
    if format == OutputFormat::Tsv {
        b"\t"
    } else {
        b","
    }
}

fn validate_batch_widths(schema: &Schema, batches: &[RowVector]) -> io::Result<()> {
    if batches
        .iter()
        .any(|batch| batch.columns.len() != schema.fields.len())
    {
        return Err(io::Error::other(
            "Result batch column count does not match output schema",
        ));
    }
    Ok(())
}

fn print_delimited(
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

pub struct OutputColumn {
    name: String,
    label: String,
    numeric: bool,
}

impl OutputColumn {
    pub fn new(name: &str, data_type: &str) -> Self {
        let label = match data_type {
            "BOOLEAN" => "bool".to_owned(),
            "UTF8" => "varchar".to_owned(),
            value => value.to_ascii_lowercase(),
        };
        let numeric = [
            "tinyint", "smallint", "int", "bigint", "uint", "real", "double", "float", "decimal",
        ]
        .iter()
        .any(|prefix| label.starts_with(prefix));
        Self {
            name: name.to_owned(),
            label,
            numeric,
        }
    }
}

#[derive(Clone, Copy)]
struct LayoutColumn {
    source: Option<usize>,
    width: usize,
}

/// Water-filling column width allocation that protects short columns and headers
/// from being crushed by a single wide outlier column, and elides middle columns
/// cleanly once the terminal cannot fit readable columns.
fn layout(
    widths: &[usize],
    headers: &[usize],
    limit: usize,
    minimum: usize,
    max_col_width: Option<usize>,
) -> Vec<LayoutColumn> {
    if widths.is_empty() {
        return Vec::new();
    }
    // Use an adaptive readable floor on normal terminals so wide schemas (e.g. 16-col
    // tables on 120 cols) elide cleanly with `…` instead of squeezing every header to `a…`.
    // Keep `minimum` untouched on very narrow widths (< 40 cols) or single-column tables.
    let slot_floor = if limit >= 40 && widths.len() > 1 {
        let target = (limit / 14).clamp(6, 10);
        let mut needs: Vec<usize> = widths
            .iter()
            .zip(headers.iter())
            .map(|(w, h)| (*w).max(*h).min(target))
            .collect();
        needs.sort_unstable();
        let median_need = needs[needs.len() / 2];
        median_need.max(minimum).min(target)
    } else {
        minimum
    };
    // Every cell takes two spaces and one separator in addition to its content.
    let count = widths
        .len()
        .min((limit.saturating_sub(1) / (slot_floor + 3)).max(1));
    let cap = max_col_width.filter(|&c| c > 0);
    let mut columns: Vec<_> = (0..count)
        .map(|index| {
            let source = if count == widths.len() || index < count / 2 {
                Some(index)
            } else if index == count / 2 {
                None
            } else {
                Some(widths.len() - (count - index))
            };
            let width = source.map_or(minimum, |idx| {
                let raw = widths[idx].max(minimum);
                cap.map_or(raw, |c| raw.min(c.max(minimum)))
            });
            LayoutColumn { source, width }
        })
        .collect();
    if count == 1 && columns[0].source.is_none() {
        let raw = widths[0].max(minimum);
        columns[0] = LayoutColumn {
            source: Some(0),
            width: cap.map_or(raw, |c| raw.min(c.max(minimum))),
        };
    }
    let budget = limit.saturating_sub(count * 3 + 1);
    let total: usize = columns.iter().map(|column| column.width).sum();
    if total <= budget {
        return columns;
    }

    // Water-filling: lock columns whose full desired width fits within the current fair share
    // so short columns and column names stay completely unclipped while wide columns absorb
    // the compression.
    let floor = minimum.min(budget / count).max(1);
    let mut locked = vec![false; count];
    let mut remaining_budget = budget;
    let mut remaining_count = count;
    // Reserve the ellipsis column at its exact narrow width (`minimum`, usually 1).
    for (i, col) in columns.iter_mut().enumerate() {
        if col.source.is_none() {
            let w = minimum.min(remaining_budget);
            col.width = w;
            locked[i] = true;
            remaining_budget = remaining_budget.saturating_sub(w);
            remaining_count -= 1;
        }
    }
    loop {
        if remaining_count == 0 {
            break;
        }
        let share = remaining_budget / remaining_count;
        let mut progress = false;
        for (i, col) in columns.iter().enumerate() {
            if !locked[i] && col.width <= share {
                locked[i] = true;
                remaining_budget = remaining_budget.saturating_sub(col.width);
                remaining_count -= 1;
                progress = true;
            }
        }
        if !progress {
            break;
        }
    }
    if let Some(raw_share) = remaining_budget.checked_div(remaining_count) {
        // Distribute remaining budget across the wide outlier columns, honoring headers first
        // when possible and splitting any leftover evenly.
        let share = raw_share.max(floor);
        let mut extra = remaining_budget.saturating_sub(share * remaining_count);
        for (i, col) in columns.iter_mut().enumerate() {
            if !locked[i] {
                let bonus = usize::from(extra > 0);
                extra = extra.saturating_sub(bonus);
                col.width = (share + bonus).min(col.width).max(floor);
            }
        }
    }
    columns
}

fn terminal_width(options: &RenderOptions) -> usize {
    if options.max_width != 0 {
        return options.max_width;
    }
    if !options.terminal && options.format == OutputFormat::Table {
        // Preserve complete values in the default format for scripts and redirected output.
        return usize::MAX;
    }
    tty_columns(options.terminal, false, 120)
}

pub(crate) fn tty_columns(tty: bool, stderr: bool, fallback: usize) -> usize {
    #[cfg(not(unix))]
    let _ = (tty, stderr);
    #[cfg(unix)]
    if tty {
        let mut size = libc::winsize {
            ws_row: 0,
            ws_col: 0,
            ws_xpixel: 0,
            ws_ypixel: 0,
        };
        // SAFETY: TIOCGWINSZ writes a winsize to the valid, initialized pointer.
        if unsafe {
            libc::ioctl(
                if stderr {
                    libc::STDERR_FILENO
                } else {
                    libc::STDOUT_FILENO
                },
                libc::TIOCGWINSZ,
                &mut size,
            )
        } == 0
            && size.ws_col != 0
        {
            return usize::from(size.ws_col);
        }
    }
    goose_ir::GlobalContext::current()
        .env_var("COLUMNS")
        .and_then(|width| width.parse::<usize>().ok())
        .filter(|width| *width > 0)
        .unwrap_or(fallback)
}

fn display_text(text: &str, markdown: bool) -> std::borrow::Cow<'_, str> {
    if !text
        .chars()
        .any(|ch| ch.is_control() || (markdown && matches!(ch, '|' | '\\')))
    {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut escaped = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            ch if ch.is_control() => escaped.extend(ch.escape_default()),
            '|' | '\\' if markdown => {
                escaped.push('\\');
                escaped.push(ch);
            }
            ch => escaped.push(ch),
        }
    }
    std::borrow::Cow::Owned(escaped)
}

pub fn clipped(text: &str, width: usize, markdown: bool) -> (&str, &'static str, usize) {
    let length = text.width();
    if length <= width {
        return (text, "", width - length);
    }
    let mut end = if text.is_ascii() {
        width.saturating_sub(1)
    } else {
        let mut end = 0;
        let mut after_joiner = false;
        for (index, ch) in text.char_indices() {
            let continues_cell =
                after_joiner || ch.width() == Some(0) || matches!(ch, '\u{1f3fb}'..='\u{1f3ff}');
            after_joiner = ch == '\u{200d}';
            if continues_cell {
                continue;
            }
            // Measure completed prefixes so selectors and joined emoji count as rendered.
            if text[..index].width() >= width {
                break;
            }
            end = index;
        }
        end
    };
    if markdown
        && text[..end]
            .bytes()
            .rev()
            .take_while(|&b| b == b'\\')
            .count()
            % 2
            != 0
    {
        end -= 1;
    }
    let shown = &text[..end];
    (shown, "…", width.saturating_sub(shown.width() + 1))
}

fn write_grid_row<'a>(
    out: &mut dyn Write,
    layout: &[LayoutColumn],
    format: OutputFormat,
    border_style: &str,
    float_digits: Option<usize>,
    scratch: &mut String,
    mut value: impl FnMut(Option<usize>) -> (Cell<'a>, bool, &'static str),
) -> io::Result<()> {
    let border = if format == OutputFormat::Box {
        "│"
    } else {
        "|"
    };
    let border_reset = if border_style.is_empty() {
        ""
    } else {
        "\x1b[0m"
    };
    for column in layout {
        let (text, right, style) = value(column.source);
        let markdown = format == OutputFormat::Markdown;
        let escaped = display_text(cell_text_human(text, scratch, "", float_digits), markdown);
        let (shown, ellipsis, pad) = clipped(&escaped, column.width, markdown);
        write!(out, "{border_style}{border}{border_reset} ")?;
        if right {
            write!(out, "{:pad$}", "")?;
        }
        let reset = if style.is_empty() { "" } else { "\x1b[0m" };
        write!(out, "{style}{shown}{ellipsis}{reset}")?;
        if !right {
            write!(out, "{:pad$}", "")?;
        }
        out.write_all(b" ")?;
    }
    writeln!(out, "{border_style}{border}{border_reset}")
}

fn grid_rule(
    out: &mut dyn Write,
    columns: &[LayoutColumn],
    (left, joint, right, rule): (&str, &str, &str, &str),
    style: &str,
) -> io::Result<()> {
    let reset = if style.is_empty() { "" } else { "\x1b[0m" };
    write!(out, "{style}{left}")?;
    for (i, column) in columns.iter().enumerate() {
        if i != 0 {
            write!(out, "{joint}")?;
        }
        for _ in 0..column.width + 2 {
            write!(out, "{rule}")?;
        }
    }
    writeln!(out, "{right}{reset}")
}

fn sanitize_multiline_line(line: &str) -> std::borrow::Cow<'_, str> {
    if !line.chars().any(|ch| ch == '\t' || ch.is_control()) {
        return std::borrow::Cow::Borrowed(line);
    }
    let mut out = String::with_capacity(line.len());
    for ch in line.chars() {
        match ch {
            '\t' => out.push_str("    "),
            '\r' => {}
            ch if ch.is_control() => out.extend(ch.escape_default()),
            ch => out.push(ch),
        }
    }
    std::borrow::Cow::Owned(out)
}

fn wrap_display_line(line: &str, max_width: usize) -> Vec<String> {
    if max_width == 0 || line.width() <= max_width {
        return vec![line.to_owned()];
    }
    let mut chunks = Vec::new();
    let mut current = String::new();
    let mut cur_w = 0usize;
    for ch in line.chars() {
        let cw = ch.width().unwrap_or(0);
        if cur_w > 0 && cur_w + cw > max_width {
            chunks.push(std::mem::take(&mut current));
            cur_w = 0;
        }
        current.push(ch);
        cur_w += cw;
    }
    if !current.is_empty() || chunks.is_empty() {
        chunks.push(current);
    }
    chunks
}

fn format_expanded_value<'a>(
    value: Cell<'a>,
    null: &'a str,
    float_digits: Option<usize>,
    scratch: &'a mut String,
) -> (String, bool, bool) {
    match value {
        Cell::Null => (null.to_owned(), true, false),
        Cell::Variant(v) => {
            scratch.clear();
            v.write_json(scratch);
            let pretty = serde_json::from_str::<serde_json::Value>(scratch)
                .and_then(|val| serde_json::to_string_pretty(&val))
                .unwrap_or_else(|_| scratch.clone());
            (pretty, false, true)
        }
        Cell::Text(text) => {
            let trimmed = text.trim();
            if ((trimmed.starts_with('{') && trimmed.ends_with('}'))
                || (trimmed.starts_with('[') && trimmed.ends_with(']')))
                && let Ok(val) = serde_json::from_str::<serde_json::Value>(trimmed)
                && let Ok(pretty) = serde_json::to_string_pretty(&val)
            {
                return (pretty, false, true);
            }
            (text.to_owned(), false, false)
        }
        other => (
            cell_text_human(other, scratch, null, float_digits).to_owned(),
            false,
            false,
        ),
    }
}

fn render_expanded(
    out: &mut dyn Write,
    columns: &[OutputColumn],
    result: &HumanRows<'_>,
    options: &RenderOptions,
    wall_ms: Option<f64>,
    auto_triggered: bool,
) -> io::Result<()> {
    let limit = terminal_width(options).min(if options.max_width == 0 && !options.terminal {
        120
    } else {
        usize::MAX
    });
    let color = options.terminal && options.color && crate::repl::color_enabled();
    let bold = if color { "\x1b[1m" } else { "" };
    let dim = if color { "\x1b[2m" } else { "" };
    let cyan = if color { "\x1b[36m" } else { "" };
    let reset = if color { "\x1b[0m" } else { "" };
    let null = options.human_null();
    let mut scratch = String::new();

    let name_widths: Vec<usize> = columns
        .iter()
        .map(|c| display_text(&c.name, false).width())
        .collect();
    let max_name = name_widths.iter().copied().max().unwrap_or(1);
    let label_cap = (limit / 3).clamp(8, 36);
    let key_width = max_name.min(label_cap).max(1);
    // Optional compact type tag when `show_types` is enabled and terminal has enough room.
    let show_types = options.show_types && limit >= key_width + 32;
    let type_width = if show_types {
        columns
            .iter()
            .map(|c| c.label.width())
            .max()
            .unwrap_or(0)
            .min(16)
    } else {
        0
    };
    let gutter_width = if options.headers {
        key_width + if show_types { type_width + 3 } else { 0 } + 3 // " │ "
    } else {
        0
    };
    let mut value_budget = limit.saturating_sub(gutter_width).max(16);
    if let Some(cap) = options.max_col_width.filter(|&c| c > 0) {
        value_budget = value_budget.min(cap.max(8));
    }

    let head_count = if result.limit == 0 {
        result.total
    } else {
        result.limit.div_ceil(2).min(result.total)
    };
    let elided_rows = result.total.saturating_sub(result.shown());

    for (display_idx, row) in result.display().enumerate() {
        let Some(row) = row else {
            if display_idx != 0 {
                writeln!(out)?;
            }
            writeln!(
                out,
                "{dim}· ({elided_rows} row{} elided){reset}",
                if elided_rows == 1 { "" } else { "s" }
            )?;
            continue;
        };
        let row_num = if display_idx < head_count {
            display_idx + 1
        } else {
            result.total - (result.shown() - display_idx) + 1
        };
        let header_label = format!("──[ Row {row_num} ]");
        let fill = limit.min(80).saturating_sub(header_label.width()).max(2);
        writeln!(out, "{dim}{header_label}{}{reset}", "─".repeat(fill))?;
        for (i, column) in columns.iter().enumerate() {
            let raw_cell = row.cell(i);
            let is_bool = matches!(raw_cell, Cell::Value(ScalarValue::Boolean(_)));
            let (formatted, is_null, _is_json) =
                format_expanded_value(raw_cell, null, options.float_digits, &mut scratch);
            let value_style = if is_null {
                dim
            } else if is_bool {
                cyan
            } else {
                ""
            };
            let value_reset = if value_style.is_empty() { "" } else { reset };
            let mut wrapped_lines = Vec::new();
            for line in formatted.split('\n') {
                let clean = sanitize_multiline_line(line);
                wrapped_lines.extend(wrap_display_line(&clean, value_budget));
            }
            if wrapped_lines.is_empty() {
                wrapped_lines.push(String::new());
            }
            for (line_idx, text_line) in wrapped_lines.iter().enumerate() {
                if options.headers {
                    if line_idx == 0 {
                        let escaped_name = display_text(&column.name, false);
                        let (shown_name, ellipsis, pad) = clipped(&escaped_name, key_width, false);
                        write!(out, "{:pad$}{bold}{shown_name}{ellipsis}{reset}", "")?;
                        if show_types {
                            let (shown_ty, ty_el, ty_pad) =
                                clipped(&column.label, type_width, false);
                            write!(out, " {dim}({shown_ty}{ty_el}){:ty_pad$}{reset}", "")?;
                        }
                        writeln!(out, " {dim}│{reset} {value_style}{text_line}{value_reset}")?;
                    } else {
                        let blank_w = gutter_width.saturating_sub(3);
                        writeln!(
                            out,
                            "{:blank_w$} {dim}│{reset} {value_style}{text_line}{value_reset}",
                            ""
                        )?;
                    }
                } else {
                    writeln!(out, "{value_style}{text_line}{value_reset}")?;
                }
            }
        }
    }
    let total = result.total;
    let shown = result.shown();
    let count = columns.len();
    let plural = |n| if n == 1 { "" } else { "s" };
    write!(out, "{dim}{total} row{}", plural(total))?;
    if shown < total {
        write!(out, " ({shown} shown)")?;
    }
    write!(out, " · {count} column{}", plural(count))?;
    if auto_triggered {
        write!(out, " · expanded (auto)")?;
    }
    if let Some(ms) = wall_ms {
        write!(out, " · {ms:.2} ms")?;
    }
    writeln!(out, "{reset}")
}

pub fn render_human(
    out: &mut dyn Write,
    columns: &[OutputColumn],
    result: &HumanRows<'_>,
    options: &RenderOptions,
    wall_ms: Option<f64>,
) -> io::Result<()> {
    let format = options.format;
    let is_box = format == OutputFormat::Box;
    let markdown = format == OutputFormat::Markdown;
    let limit = terminal_width(options);
    let color = options.terminal && options.color && !markdown && crate::repl::color_enabled();
    let bold = if color { "\x1b[1m" } else { "" };
    let dim = if color { "\x1b[2m" } else { "" };
    let cyan = if color { "\x1b[36m" } else { "" };
    let reset = if color { "\x1b[0m" } else { "" };
    let border_style = if is_box && color { dim } else { "" };
    let null = options.human_null();
    let mut scratch = String::new();
    if format == OutputFormat::Expanded
        || (matches!(format, OutputFormat::Box | OutputFormat::Table)
            && options.expanded == crate::config::ExpandedMode::On)
    {
        return render_expanded(out, columns, result, options, wall_ms, false);
    }
    if format == OutputFormat::Line {
        for (index, row) in result.display().enumerate() {
            if index != 0 {
                writeln!(out)?;
            }
            let Some(row) = row else {
                writeln!(out, "·")?;
                continue;
            };
            for (i, column) in columns.iter().enumerate() {
                let label = display_text(&column.name, false);
                let value = display_text(
                    cell_text_human(row.cell(i), &mut scratch, null, options.float_digits),
                    false,
                );
                if options.headers {
                    writeln!(out, "{label} = {value}")?;
                } else {
                    writeln!(out, "{value}")?;
                }
            }
        }
        return Ok(());
    }

    let minimum = if markdown && options.headers { 4 } else { 1 };
    if limit < minimum + 4 {
        // There are too few columns for even one cell with its borders and padding.
        return writeln!(out, "…");
    }
    let header_widths: Vec<_> = columns
        .iter()
        .map(|column| {
            if options.headers {
                let name = display_text(&column.name, markdown).width();
                if is_box && options.show_types {
                    name.max(column.label.width())
                } else {
                    name
                }
            } else {
                minimum
            }
        })
        .collect();
    let mut widths = header_widths.clone();
    for row in result.display().flatten() {
        for (index, width) in widths.iter_mut().enumerate() {
            let value = cell_text_human(row.cell(index), &mut scratch, null, options.float_digits);
            *width = (*width).max(display_text(value, markdown).width());
        }
    }
    let layout = layout(
        &widths,
        &header_widths,
        limit,
        minimum,
        options.max_col_width,
    );
    let shown_columns = layout
        .iter()
        .filter(|column| column.source.is_some())
        .count();
    if matches!(format, OutputFormat::Box | OutputFormat::Table)
        && options.expanded == crate::config::ExpandedMode::Auto
    {
        let headers_clipped = options.headers
            && layout.iter().any(|c| {
                c.source
                    .is_some_and(|idx| c.width < display_text(&columns[idx].name, false).width())
            });
        let total_desired: usize = widths.iter().sum::<usize>() + widths.len() * 3 + 1;
        if shown_columns < columns.len()
            || headers_clipped
            || (result.shown() > 0 && result.shown() <= 3 && total_desired > limit)
        {
            return render_expanded(out, columns, result, options, wall_ms, true);
        }
    }
    let ascii = ("+", "+", "+", "-");
    if is_box {
        grid_rule(out, &layout, ("┌", "┬", "┐", "─"), border_style)?;
    } else if !markdown {
        grid_rule(out, &layout, ascii, "")?;
    }
    if options.headers {
        write_grid_row(
            out,
            &layout,
            format,
            border_style,
            options.float_digits,
            &mut scratch,
            |source| {
                (
                    Cell::Text(source.map_or("…", |index| &columns[index].name)),
                    false,
                    if is_box { bold } else { "" },
                )
            },
        )?;
        if is_box {
            if options.show_types {
                write_grid_row(
                    out,
                    &layout,
                    format,
                    border_style,
                    options.float_digits,
                    &mut scratch,
                    |source| {
                        (
                            Cell::Text(source.map_or("", |index| &columns[index].label)),
                            false,
                            dim,
                        )
                    },
                )?;
            }
            grid_rule(out, &layout, ("├", "┼", "┤", "─"), border_style)?;
        } else if markdown {
            for column in &layout {
                out.write_all(b"| ")?;
                let right = column.source.is_some_and(|index| columns[index].numeric);
                for _ in 0..column.width - usize::from(right) {
                    out.write_all(b"-")?;
                }
                if right {
                    out.write_all(b":")?;
                }
                out.write_all(b" ")?;
            }
            out.write_all(b"|\n")?;
        } else {
            grid_rule(out, &layout, ascii, "")?;
        }
    }
    for row in result.display() {
        write_grid_row(
            out,
            &layout,
            format,
            border_style,
            options.float_digits,
            &mut scratch,
            |source| {
                let Some(row) = &row else {
                    return (Cell::Text("·"), false, dim);
                };
                let Some(index) = source else {
                    return (Cell::Text("…"), false, dim);
                };
                let right = columns[index].numeric;
                match row.cell(index) {
                    Cell::Null => (Cell::Text(null), right, dim),
                    value @ Cell::Value(ScalarValue::Boolean(_)) => (value, right, cyan),
                    value => (value, right, ""),
                }
            },
        )?;
    }
    let total = result.total;
    let shown = result.shown();
    let plural = |count| if count == 1 { "" } else { "s" };
    if is_box {
        grid_rule(out, &layout, ("└", "┴", "┘", "─"), border_style)?;
        write!(out, "{dim}{total} row{}", plural(total))?;
        if shown < total {
            write!(out, " ({shown} shown)")?;
        }
        let count = columns.len();
        write!(out, " · {count} column{}", plural(count))?;
        if shown_columns < count {
            write!(out, " ({shown_columns} shown)")?;
        }
        if let Some(ms) = wall_ms {
            write!(out, " · {ms:.2} ms")?;
        }
        writeln!(out, "{reset}")
    } else if markdown {
        Ok(())
    } else {
        grid_rule(out, &layout, ascii, "")?;
        if shown < total {
            writeln!(out, "({total} rows, {shown} shown)")
        } else {
            writeln!(out, "({total} row{})", plural(total))
        }
    }
}

fn filter_tables(schema: &Schema, batches: &[RowVector], pattern: &str) -> Vec<RowVector> {
    let Some(column) = schema
        .fields
        .iter()
        .position(|field| field.name == "table_name")
    else {
        return batches.to_vec();
    };
    batches.iter().map(|batch| {
        let mut selected = goose_vector::MutableBitmap::with_capacity(batch.num_rows);
        for row in 0..batch.num_rows {
            let matches = batch.selection.as_ref().is_none_or(|mask| mask.is_selected(row))
                && matches!(cell(&batch.columns[column], row), Cell::Text(name) if crate::repl::table_matches(name, pattern));
            selected.push(matches);
        }
        batch.clone().with_selection(goose_vector::SelectivityVector::from_bitmap(selected.freeze()))
    }).collect()
}

pub struct QueryOutput {
    pub query_id: String,
    pub wall_ms: f64,
    pub schema: Schema,
    pub batches: Vec<RowVector>,
    pub routing_mode: goose_control::RoutingMode,
    pub total_rows: usize,
    pub bytes_scanned: u64,
    pub pruned_files: u64,
    pub file_counts_incomplete: bool,
    pub pruned_row_groups: u64,
    pub plans: String,
    pub profile: Option<ProfileNodeDto>,
    pub sink_summary: Option<goose_io::SinkCommitSummary>,
    pub explain_text: Option<String>,
}

pub(crate) const AGENT_MAX_VALUE_CHARS: usize = 512;
pub(crate) const AGENT_MAX_PAYLOAD_BYTES: usize = 256 * 1024;

fn agent_type_label(data_type: &str) -> &str {
    match data_type {
        "UTF8" => "VARCHAR",
        other => other,
    }
}

fn clip_agent_cell_text(text: &str) -> (std::borrow::Cow<'_, str>, bool) {
    let total = text.chars().count();
    if total > AGENT_MAX_VALUE_CHARS {
        let prefix: String = text.chars().take(AGENT_MAX_VALUE_CHARS).collect();
        (
            std::borrow::Cow::Owned(format!("{prefix}...[truncated, {total} chars]")),
            true,
        )
    } else {
        (std::borrow::Cow::Borrowed(text), false)
    }
}

/// Renders compact typed-header Markdown tables without Unicode borders or padding, plus an
/// explicit machine-readable truncation footer when rows or cells are truncated.
pub fn render_agent_markdown(
    out: &mut dyn Write,
    schema: &Schema,
    batches: &[RowVector],
    options: &RenderOptions,
) -> io::Result<(usize, usize)> {
    let total: usize = batches.iter().map(RowVector::active_rows).sum();
    if schema.fields.is_empty() {
        return Ok((0, total));
    }
    let limit = if options.max_rows == 0 {
        usize::MAX
    } else {
        options.max_rows
    };
    if options.headers {
        for field in &schema.fields {
            let data_type = goose_control::catalog::format_data_type(&field.data_type);
            let label = format!("{}:{}", field.name, agent_type_label(&data_type));
            write!(out, "| {} ", display_text(&label, true))?;
        }
        out.write_all(b"|\n")?;
        for _ in &schema.fields {
            out.write_all(b"| --- ")?;
        }
        out.write_all(b"|\n")?;
    }
    let null = options.human_null();
    let mut scratch = String::new();
    let mut shown = 0usize;
    let mut any_cell_clipped = false;
    'batches: for batch in batches {
        for row in rows(batch) {
            if shown >= limit {
                break 'batches;
            }
            for col in &batch.columns {
                let raw = cell_text(cell(col, row), &mut scratch, null);
                let (bounded, clipped_cell) = clip_agent_cell_text(raw);
                any_cell_clipped |= clipped_cell;
                write!(out, "| {} ", display_text(&bounded, true))?;
            }
            out.write_all(b"|\n")?;
            shown += 1;
        }
    }
    if shown < total {
        let more_rows = total - shown;
        let cell_note = if any_cell_clipped {
            " cells_clipped=true"
        } else {
            ""
        };
        writeln!(
            out,
            "[truncated: shown={shown} total={total} more_rows={more_rows}{cell_note}; pass --max-rows 0 or add LIMIT/OFFSET to inspect more]"
        )?;
    } else if any_cell_clipped {
        writeln!(
            out,
            "[truncated: cell values clipped at {AGENT_MAX_VALUE_CHARS} chars; use --format jsonl for full values]"
        )?;
    }
    Ok((shown, total))
}

fn sum_profile_scanned_rows(node: &ProfileNodeDto) -> u64 {
    if node.children.is_empty() {
        node.metrics.rows_out
    } else {
        node.children.iter().map(sum_profile_scanned_rows).sum()
    }
}

fn sum_profile_spilled_bytes(node: &ProfileNodeDto) -> u64 {
    node.metrics.spilled_bytes
        + node
            .children
            .iter()
            .map(sum_profile_spilled_bytes)
            .sum::<u64>()
}

fn write_agent_cost_summary(
    res: &QueryOutput,
    shown_rows: usize,
    total_rows: usize,
    err: &mut dyn Write,
) -> io::Result<()> {
    let scanned_rows = res
        .profile
        .as_ref()
        .map_or(total_rows as u64, sum_profile_scanned_rows);
    let spilled_bytes = res.profile.as_ref().map_or(0, sum_profile_spilled_bytes);
    write!(err, "[goose] elapsed={:.1}ms ", res.wall_ms)?;
    if shown_rows < total_rows {
        write!(err, "rows={shown_rows}/{total_rows}")?;
    } else {
        write!(err, "rows={total_rows}")?;
    }
    write!(
        err,
        " scanned_rows={scanned_rows} scanned_bytes={}",
        bytes(res.bytes_scanned)
    )?;
    if spilled_bytes > 0 {
        write!(err, " spilled_bytes={}", bytes(spilled_bytes))?;
    }
    writeln!(err)
}

pub(crate) fn truncate_agent_value(value: serde_json::Value) -> (serde_json::Value, bool) {
    match value {
        serde_json::Value::String(s) => {
            let total = s.chars().count();
            if total > AGENT_MAX_VALUE_CHARS {
                let prefix: String = s.chars().take(AGENT_MAX_VALUE_CHARS).collect();
                (
                    serde_json::Value::String(format!("{prefix}...[truncated, {total} chars]")),
                    true,
                )
            } else {
                (serde_json::Value::String(s), false)
            }
        }
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            let serialized = serde_json::to_string(&value).unwrap_or_default();
            let total = serialized.chars().count();
            if total > AGENT_MAX_VALUE_CHARS {
                let prefix: String = serialized.chars().take(AGENT_MAX_VALUE_CHARS).collect();
                (
                    serde_json::Value::String(format!("{prefix}...[truncated, {total} chars]")),
                    true,
                )
            } else {
                (value, false)
            }
        }
        other => (other, false),
    }
}

pub(crate) fn bound_agent_rows(
    rows: impl IntoIterator<Item = Vec<serde_json::Value>>,
    max_bytes: usize,
) -> (Vec<Vec<serde_json::Value>>, bool) {
    let rows = rows.into_iter();
    let mut bounded = Vec::with_capacity(rows.size_hint().0);
    let mut truncated = false;
    let mut used_bytes = 0usize;
    for row in rows {
        let mut clipped_row = Vec::with_capacity(row.len());
        let mut row_clipped = false;
        for cell in row {
            let (cell, did_clip) = truncate_agent_value(cell);
            row_clipped |= did_clip;
            clipped_row.push(cell);
        }
        let row_bytes = serde_json::to_string(&clipped_row).map_or(0, |s| s.len());
        if !bounded.is_empty() && used_bytes.saturating_add(row_bytes) > max_bytes {
            truncated = true;
            break;
        }
        used_bytes = used_bytes.saturating_add(row_bytes);
        truncated |= row_clipped;
        bounded.push(clipped_row);
    }
    (bounded, truncated)
}

impl QueryOutput {
    pub(crate) fn metadata(
        &self,
        count: usize,
        returned: usize,
        truncated: bool,
    ) -> serde_json::Value {
        json!({
            "version": 1,
            "schema": goose_control::catalog::schema_to_field_dtos(&self.schema),
            "row_count": count, "returned_rows": returned, "truncated": truncated,
            "summary": {
                "query_id": self.query_id, "wall_ms": self.wall_ms, "bytes_scanned": self.bytes_scanned,
                "routing_mode": self.routing_mode, "pruned_files": self.pruned_files,
                "pruned_row_groups": self.pruned_row_groups,
                "rows_written": self.sink_summary.as_ref().map(|s| s.rows_written),
            }
        })
    }
    pub(crate) fn extract_grid(
        &self,
        options: &RenderOptions,
        max_rows: usize,
    ) -> (Vec<GridColumn>, Vec<Vec<GridCell>>, usize) {
        let filtered;
        let batches =
            if let Some(pattern) = options.table_pattern.as_deref().filter(|p| !p.is_empty()) {
                filtered = filter_tables(&self.schema, &self.batches, pattern);
                filtered.as_slice()
            } else {
                &self.batches
            };
        let columns: Vec<GridColumn> = self
            .schema
            .fields
            .iter()
            .map(|field| {
                let data_type = goose_control::catalog::format_data_type(&field.data_type);
                let col = OutputColumn::new(&field.name, &data_type);
                GridColumn {
                    name: col.name,
                    type_label: col.label,
                    numeric: col.numeric,
                }
            })
            .collect();
        let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
        let limit = if max_rows == 0 {
            total_rows
        } else {
            total_rows.min(max_rows)
        };
        let mut grid_rows = Vec::with_capacity(limit.min(4096));
        let null_str = options.human_null();
        let mut scratch = String::new();
        'batches: for batch in batches {
            if batch.columns.len() != columns.len() {
                continue;
            }
            for row_idx in rows(batch) {
                if grid_rows.len() >= limit {
                    break 'batches;
                }
                grid_rows.push(extract_row_cells(
                    batch,
                    row_idx,
                    null_str,
                    options.float_digits,
                    &mut scratch,
                ));
            }
        }
        (columns, grid_rows, total_rows)
    }

    /// Extracts leading rows and (when `total_rows > max_rows`) trailing rows for compact inline
    /// previews with middle elision.
    pub(crate) fn extract_preview_grid(
        &self,
        options: &RenderOptions,
        max_rows: usize,
    ) -> PreviewGrid {
        let filtered;
        let batches =
            if let Some(pattern) = options.table_pattern.as_deref().filter(|p| !p.is_empty()) {
                filtered = filter_tables(&self.schema, &self.batches, pattern);
                filtered.as_slice()
            } else {
                &self.batches
            };
        let columns: Vec<GridColumn> = self
            .schema
            .fields
            .iter()
            .map(|field| {
                let data_type = goose_control::catalog::format_data_type(&field.data_type);
                let col = OutputColumn::new(&field.name, &data_type);
                GridColumn {
                    name: col.name,
                    type_label: col.label,
                    numeric: col.numeric,
                }
            })
            .collect();
        let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
        if max_rows == 0 || total_rows <= max_rows {
            let (columns, head_rows, total_rows) = self.extract_grid(options, max_rows);
            return PreviewGrid {
                columns,
                head_rows,
                tail_rows: Vec::new(),
                total_rows,
            };
        }
        let tail_cap = (max_rows / 4).clamp(1, 5);
        let head_cap = max_rows.saturating_sub(tail_cap).max(1);
        let tail_start = total_rows.saturating_sub(tail_cap);
        let mut head_rows = Vec::with_capacity(head_cap);
        let mut tail_rows = Vec::with_capacity(tail_cap);
        let null_str = options.human_null();
        let mut scratch = String::new();
        let mut seen = 0usize;
        for batch in batches {
            if batch.columns.len() != columns.len() {
                continue;
            }
            let batch_len = batch.active_rows();
            if seen >= head_cap && seen + batch_len <= tail_start {
                seen += batch_len;
                continue;
            }
            for row_idx in rows(batch) {
                if seen < head_cap {
                    head_rows.push(extract_row_cells(
                        batch,
                        row_idx,
                        null_str,
                        options.float_digits,
                        &mut scratch,
                    ));
                } else if seen >= tail_start {
                    tail_rows.push(extract_row_cells(
                        batch,
                        row_idx,
                        null_str,
                        options.float_digits,
                        &mut scratch,
                    ));
                }
                seen += 1;
            }
        }
        PreviewGrid {
            columns,
            head_rows,
            tail_rows,
            total_rows,
        }
    }
}

pub(crate) struct PreviewGrid {
    pub(crate) columns: Vec<GridColumn>,
    pub(crate) head_rows: Vec<Vec<GridCell>>,
    pub(crate) tail_rows: Vec<Vec<GridCell>>,
    pub(crate) total_rows: usize,
}

fn extract_row_cells(
    batch: &RowVector,
    row_idx: usize,
    null_str: &str,
    float_digits: Option<usize>,
    scratch: &mut String,
) -> Vec<GridCell> {
    let mut row_cells = Vec::with_capacity(batch.columns.len());
    for col in &batch.columns {
        let c = cell(col, row_idx);
        let kind = match &c {
            Cell::Null => GridCellKind::Null,
            Cell::Variant(_) => GridCellKind::Variant,
            Cell::Value(ScalarValue::Boolean(_)) => GridCellKind::Bool,
            Cell::Value(
                ScalarValue::Int8(_)
                | ScalarValue::Int16(_)
                | ScalarValue::Int32(_)
                | ScalarValue::Int64(_)
                | ScalarValue::UInt8(_)
                | ScalarValue::UInt16(_)
                | ScalarValue::UInt32(_)
                | ScalarValue::UInt64(_)
                | ScalarValue::Float32(_)
                | ScalarValue::Float64(_)
                | ScalarValue::Decimal128(..),
            ) => GridCellKind::Number,
            _ => GridCellKind::Text,
        };
        let text = cell_text_human(c, scratch, null_str, float_digits).to_owned();
        row_cells.push(GridCell { text, kind });
    }
    row_cells
}

#[derive(Clone, Debug)]
pub struct GridColumn {
    pub name: String,
    pub type_label: String,
    pub numeric: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GridCellKind {
    Null,
    Bool,
    Number,
    Variant,
    Text,
}

#[derive(Clone, Debug)]
pub struct GridCell {
    pub text: String,
    pub kind: GridCellKind,
}

impl From<goose_control::QueryExecutionResponse> for QueryOutput {
    fn from(res: goose_control::QueryExecutionResponse) -> Self {
        Self {
            plans: format!(
                "== Logical Plan ==\n{}\n== Optimized Logical Plan ==\n{}\n== Physical Plan ({:?}) ==\n{}",
                res.logical_plan, res.optimized_plan, res.routing_mode, res.physical_plan
            ),
            query_id: res.query_id,
            wall_ms: res.wall_ms,
            schema: res.schema,
            batches: res.batches,
            routing_mode: res.routing_mode,
            total_rows: res.total_rows,
            bytes_scanned: res.bytes_scanned,
            pruned_files: res.pruned_files,
            file_counts_incomplete: res.file_counts_incomplete,
            pruned_row_groups: res.pruned_row_groups,
            profile: res.profile,
            sink_summary: res.sink_summary,
            explain_text: res.explain_text,
        }
    }
}

pub fn render_sql_output(
    res: &QueryOutput,
    options: &RenderOptions,
    show_explain: bool,
    show_profile: bool,
    out: &mut dyn Write,
    err: &mut dyn Write,
) -> io::Result<()> {
    if show_explain && !res.plans.is_empty() {
        out.flush()?;
        writeln!(err, "{}", res.plans)?;
        err.flush()?;
    }

    if let Some(ref explain_txt) = res.explain_text
        && !matches!(
            options.format,
            OutputFormat::Csv
                | OutputFormat::Tsv
                | OutputFormat::Jsonl
                | OutputFormat::Json
                | OutputFormat::Agent
        )
    {
        writeln!(out, "{explain_txt}")?;
        if options.agent_mode {
            out.flush()?;
            write_agent_cost_summary(res, res.total_rows, res.total_rows, err)?;
            err.flush()?;
        }
        return Ok(());
    }

    // EXPLAIN carries its plan outside the data batches. Render it as one result cell.
    let plan;
    let (schema, rows) = if let Some(text) = &res.explain_text
        && options.format != OutputFormat::Agent
    {
        let field = goose_ir::Field::new("explain", goose_ir::DataType::Utf8, false);
        let column = Vector::new_constant(ScalarValue::Utf8(text.clone()), 1);
        plan = RowVector::new(Schema::new(vec![field]).into(), vec![column])
            .map_err(io::Error::other)?;
        (plan.schema.as_ref(), std::slice::from_ref(&plan))
    } else {
        (&res.schema, res.batches.as_slice())
    };
    validate_batch_widths(schema, rows)?;
    let filtered;
    let batches = if let Some(pattern) = options.table_pattern.as_deref().filter(|p| !p.is_empty())
    {
        filtered = filter_tables(schema, rows, pattern);
        filtered.as_slice()
    } else {
        rows
    };
    let format = options.format;
    let (shown_rows, total_rows) = if options.agent_table {
        render_agent_markdown(out, schema, batches, options)?
    } else {
        match format {
            OutputFormat::Box
            | OutputFormat::Table
            | OutputFormat::Markdown
            | OutputFormat::Line
            | OutputFormat::Expanded => {
                let result = HumanRows::from_batches(batches, options.max_rows);
                let columns: Vec<_> = schema
                    .fields
                    .iter()
                    .map(|field| {
                        let data_type = goose_control::catalog::format_data_type(&field.data_type);
                        OutputColumn::new(&field.name, &data_type)
                    })
                    .collect();
                render_human(out, &columns, &result, options, Some(res.wall_ms))?;
                (result.shown(), result.total)
            }
            OutputFormat::Csv | OutputFormat::Tsv => {
                print_delimited(out, schema, batches, options)?;
                let count = batches.iter().map(RowVector::active_rows).sum();
                (count, count)
            }
            OutputFormat::Jsonl => {
                print_jsonl(out, schema, batches)?;
                let count = batches.iter().map(RowVector::active_rows).sum();
                (count, count)
            }
            OutputFormat::Agent => {
                let limit = if options.max_rows == 0 {
                    100
                } else {
                    options.max_rows
                };
                let (_, raw_rows, count, mut truncated) =
                    goose_control::batches_to_json_rows(&res.schema, batches, limit);
                let (rows, payload_truncated) = bound_agent_rows(raw_rows, AGENT_MAX_PAYLOAD_BYTES);
                truncated |= payload_truncated;
                let returned = rows.len();
                let mut envelope = res.metadata(count, returned, truncated);
                envelope["rows"] = rows.into();
                if options.drafts.is_some() && !res.schema.fields.is_empty() {
                    envelope["summary"]["scratch_id"] = json!(res.query_id);
                }
                if let Some(text) = &res.explain_text {
                    envelope["explain"] = json!(text);
                }
                serde_json::to_writer(&mut *out, &envelope)?;
                writeln!(out)?;
                (returned, count)
            }
            OutputFormat::Json => {
                let (cols, rows, total_rows, _) =
                    goose_control::batches_to_json_rows(schema, batches, usize::MAX);
                let encode_report = res
                    .sink_summary
                    .as_ref()
                    .and_then(|s| s.aggregated_encode_report(res.wall_ms));
                let mut response = json!({
                    "query_id": res.query_id,
                    "routing_mode": res.routing_mode,
                    "wall_ms": res.wall_ms,
                    "total_rows": total_rows,
                    "columns": cols,
                    "rows": rows,
                    "sink_summary": res.sink_summary,
                    "encode_report": encode_report,
                    "profile": if show_profile { serde_json::to_value(&res.profile).ok() } else { None },
                });
                if let Some(id) = crate::profile::capture_id() {
                    response["capture_id"] = id.into();
                }
                // Keep one complete JSON document per statement, including in scripts.
                writeln!(out, "{response}")?;
                (total_rows, total_rows)
            }
        }
    };

    if options.agent_mode {
        out.flush()?;
        write_agent_cost_summary(res, shown_rows, total_rows, err)?;
    }

    if options.terminal
        && options.table_pattern.as_deref() == Some("")
        && res.total_rows == 0
        && res
            .schema
            .fields
            .first()
            .is_some_and(|field| field.name == "table_name")
    {
        out.flush()?;
        writeln!(
            err,
            "Hint: no tables in the default session; try 'SHOW TABLES FROM sample' or 'use sample.tpch'."
        )?;
    }

    if let Some(sink) = res.sink_summary.as_ref().filter(|_| {
        show_profile
            || matches!(
                format,
                OutputFormat::Csv
                    | OutputFormat::Tsv
                    | OutputFormat::Json
                    | OutputFormat::Line
                    | OutputFormat::Expanded
            )
    }) {
        let mut meta = vec![
            format!("format={:?}", sink.format),
            format!("mode={:?}", sink.write_mode),
            format!("rows={}", sink.rows_written),
            format!("files={}", sink.files_written),
            format!(
                "bytes={} ({:.2} MiB)",
                sink.bytes_written,
                sink.bytes_written as f64 / (1024.0 * 1024.0)
            ),
            format!("wall={:.2} ms", res.wall_ms),
        ];
        if let Some(v) = sink.format_version {
            meta.push(format!("iceberg=v{v}"));
        }
        if let Some(sid) = sink.snapshot_id {
            meta.push(format!("snapshot_id={sid}"));
        }
        let summary = meta.join(", ");
        out.flush()?;
        writeln!(err, "ETL Sink Commit [{summary}]")?;
    }

    if show_profile && format != OutputFormat::Json {
        out.flush()?;
        let pruned_files = if res.file_counts_incomplete {
            "unknown".to_owned()
        } else {
            res.pruned_files.to_string()
        };
        writeln!(
            err,
            "\nWhite-Box Profile [routing={:?}, wall={:.2} ms, rows={}, bytes_scanned={}, pruned_rgs={}, pruned_files={pruned_files}]:",
            res.routing_mode, res.wall_ms, res.total_rows, res.bytes_scanned, res.pruned_row_groups
        )?;
        if let Some(ref root) = res.profile {
            print_profile_node(root, TreePrefix::default(), err)?;
        }
        if let Some(ref rep) = res
            .sink_summary
            .as_ref()
            .and_then(|s| s.aggregated_encode_report(res.wall_ms))
        {
            print_adaptive_encode_report(rep, err)?;
        }
    }
    err.flush()
}

fn print_adaptive_encode_report(
    rep: &goose_io::ParquetEncodeReport,
    out: &mut dyn Write,
) -> io::Result<()> {
    writeln!(
        out,
        "\nParquet Encoder Report [profile={}, row_group_rows={}, compression_ratio={:.2}x, throughput={:.1} MB/s]:",
        rep.profile.as_str(),
        rep.chosen_row_group_rows,
        rep.compression_ratio,
        rep.throughput_mb_s
    )?;
    writeln!(
        out,
        "  {:<22} {:<10} {:<18} {:<18} {:<12} {:<10} reason",
        "column", "type", "encoding", "fallback", "compression", "page_sz"
    )?;
    for col in &rep.columns {
        writeln!(
            out,
            "  {:<22} {:<10} {:<18} {:<18} {:<12} {:<10} {}",
            col.column,
            col.data_type,
            col.encoding,
            col.fallback_encoding,
            col.compression,
            format!("{}K", col.data_page_size_limit / 1024),
            col.reason
        )?;
    }
    Ok(())
}

fn print_profile_node(
    node: &ProfileNodeDto,
    pad: TreePrefix,
    out: &mut dyn Write,
) -> io::Result<()> {
    let m = &node.metrics;
    let mut extras = Vec::new();
    if let Some(timing) = &m.scan_timing {
        let cpu = timing
            .sampled_source_cpu_ms
            .map_or_else(|| "unavailable".into(), |n| format!("{n:.3}"));
        extras.push(format!("sampled_source_cpu_ms={cpu}, sampled_source_wall_ms={:.3}, cpu_samples={}/{}, unavailable_samples={}, claim_ms={:.3}, claims={}",
            timing.sampled_source_wall_ms, timing.cpu_samples, timing.read_intervals,
            timing.unavailable_samples, timing.claim_ms, timing.claim_calls));
    }
    if let Some(t) = &m.output_schedule {
        let cpu = |ns: u64| {
            if t.cpu_samples == t.admitted && t.cpu_samples > 0 {
                format!("{:.3}", ns as f64 / 1e6)
            } else {
                "unavailable".to_owned()
            }
        };
        extras.push(format!(
            "output drivers(active/admitted/requested)={}/{}/{} batches={} finishes={} worker_ms={:.3} finish_driver_ms={:.3} cpu_samples={} cpu_ms={} finish_cpu_ms={} limited(order/exchange/memory)={}/{}/{} finish_only={}/{}",
            t.active, t.admitted, t.requested, t.batches, t.finishes,
            t.wall_ns as f64 / 1e6, t.finish_wall_ns as f64 / 1e6, t.cpu_samples,
            cpu(t.cpu_ns), cpu(t.finish_cpu_ns), t.ordered_runs, t.exchange_limited_runs,
            t.memory_limited_runs, t.finish_only_runs, t.runs
        ));
    }
    if m.morsels_processed > 0 {
        extras.push(format!("morsels={}", m.morsels_processed));
    }
    if m.bytes_scanned > 0 {
        extras.push(format!("bytes={}", m.bytes_scanned));
    }
    if m.pruned_row_groups > 0 {
        extras.push(format!("pruned_rgs={}", m.pruned_row_groups));
    }
    if m.file_counts_incomplete {
        extras.push("pruned_files=unknown".into());
    } else if m.pruned_files > 0 {
        extras.push(format!("pruned_files={}", m.pruned_files));
    }
    let extra_str = if extras.is_empty() {
        String::new()
    } else {
        format!(", {}", extras.join(", "))
    };
    writeln!(
        out,
        "{pad}{} [rows_in={}, rows_out={}, wall_ms={:.3}{extra_str}]",
        node.operator, m.rows_in, m.rows_out, m.wall_time_ms
    )?;
    for (i, child) in node.children.iter().enumerate() {
        print_profile_node(child, pad.child(i + 1 == node.children.len()), out)?;
    }
    Ok(())
}
