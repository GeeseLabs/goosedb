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

//! Cell decoding, scalar text formatting, width clipping, and output column metadata.

use std::borrow::Cow;
use std::fmt::Write as _;

use goose_ir::ScalarValue;
use goose_ir::variant::VariantRef;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use unicode_width::UnicodeWidthChar as _;
use unicode_width::UnicodeWidthStr as _;

pub(crate) enum Cell<'a> {
    Value(ScalarValue),
    Text(&'a str),
    Variant(VariantRef<'a>),
    Null,
}

pub(crate) fn cell(vector: &Vector, row: usize) -> Cell<'_> {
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

pub(crate) fn rows(batch: &RowVector) -> impl Iterator<Item = usize> + '_ {
    (0..batch.num_rows).filter(|&row| {
        batch
            .selection
            .as_ref()
            .is_none_or(|mask| mask.is_selected(row))
    })
}

pub(crate) fn format_number_or_date(value: &ScalarValue, scratch: &mut String) {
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

pub(crate) fn cell_text<'a>(value: Cell<'a>, scratch: &'a mut String, null: &'a str) -> &'a str {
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

pub(crate) fn cell_text_human<'a>(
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

pub struct OutputColumn {
    pub(crate) name: String,
    pub(crate) label: String,
    pub(crate) numeric: bool,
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

pub(crate) fn display_text(text: &str, markdown: bool) -> Cow<'_, str> {
    if !text
        .chars()
        .any(|ch| ch.is_control() || (markdown && matches!(ch, '|' | '\\')))
    {
        return Cow::Borrowed(text);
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
    Cow::Owned(escaped)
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
