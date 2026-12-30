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

//! Streaming batch builder and validator for CSV/TSV and JSONL/JSON text morsels.

use std::collections::HashMap;
use std::sync::Arc;

use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::ConstantVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::IoError;
use crate::text_source::CsvColumns;
use crate::text_source::TextMorsel;
use crate::text_source::column;
use crate::text_source::csv;
use crate::text_source::csv::CsvCursor;
use crate::text_source::csv::CsvRecord;
use crate::text_source::format_csv_error;
use crate::text_source::infer;
use crate::text_source::jsonl;
use crate::text_source::wrap_csv_error;
use crate::text_stream::MAX_TEXT_RECORD_BYTES;

/// A physical column whose value the path of the file also states.
struct PathColumn<'a> {
    builder: usize,
    phys: usize,
    value: &'a ScalarValue,
    /// Whether each buffered record leaves the column out. The path then supplies it.
    omitted: Vec<bool>,
}

pub(crate) struct TextOutput<'a> {
    morsel: &'a TextMorsel,
    schema: Arc<Schema>,
    projection: Vec<usize>,
    needed_phys: Vec<usize>,
    phys_pos_map: HashMap<usize, usize>,
    extra_leaves: Vec<(usize, usize)>,
    value_copies: usize,
    csv_validate: Vec<(usize, String)>,
    strict_inferred_int: Vec<bool>,
    csv_line: Option<usize>,
    csv_prev_cr: bool,
    json_validate: Vec<usize>,
    json_projection: jsonl::Projection,
    json_line: usize,
    variant_fields: Vec<Option<&'a goose_ir::variant::json::FieldProjection>>,
    builders: Vec<column::Column>,
    path_columns: Vec<PathColumn<'a>>,
    buffered_rows: usize,
    buffered_bytes: usize,
    batch_size: usize,
    batch_bytes: usize,
    emit: &'a mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
}

impl<'a> TextOutput<'a> {
    pub(crate) fn new(
        morsel: &'a TextMorsel,
        batch_size: usize,
        batch_bytes: usize,
        emit: &'a mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<Self, IoError> {
        let projection = morsel
            .projection
            .clone()
            .unwrap_or_else(|| (0..morsel.full_schema.len()).collect());
        let schema = morsel
            .full_schema
            .project(&projection)
            .map_err(IoError::from)?;
        let requested = morsel
            .json_leaves()
            .iter()
            .map(|leaf| goose_vector::VariantLeaf {
                output: projection
                    .iter()
                    .position(|&physical| physical == leaf.output)
                    .expect("projected leaf root"),
                ..leaf.clone()
            })
            .collect::<Vec<_>>();
        let (schema, _) = goose_vector::VariantLeaf::projected_schema(&requested, schema)
            .ok_or_else(|| IoError::internal("Variant leaf root outside the projection"))?;
        // Disjoint leaves share the original raw row-byte bound. Reading both
        // an ancestor and a descendant can retain the same bytes more than once.
        let value_copies = requested
            .iter()
            .map(|leaf| {
                requested
                    .iter()
                    .filter(|other| {
                        other.output == leaf.output && leaf.path.starts_with(&other.path)
                    })
                    .count()
            })
            .max()
            .unwrap_or(1);
        let mut seen = HashMap::new();
        let mut extra_leaves = Vec::new();
        for leaf in morsel.json_leaves() {
            let ordinal = seen.entry(leaf.output).or_insert(0usize);
            if *ordinal != 0 {
                extra_leaves.push((leaf.output, *ordinal));
            }
            *ordinal += 1;
        }
        let schema = Arc::new(schema);
        let mut needed_phys = projection
            .iter()
            .copied()
            .filter(|&i| i < morsel.physical_schema.len())
            .collect::<Vec<_>>();
        needed_phys.sort_unstable();
        needed_phys.dedup();
        let phys_pos_map = needed_phys
            .iter()
            .enumerate()
            .map(|(p, &i)| (i, p))
            .collect();
        let builders = needed_phys
            .iter()
            .map(|&i| {
                let leaves: Vec<_> = morsel
                    .json_leaves()
                    .iter()
                    .filter(|l| l.output == i)
                    .collect();
                if !leaves.is_empty() {
                    return column::Column::leaves(&leaves, batch_size.min(4096));
                }
                column::Column::new(
                    &morsel.physical_schema.fields[i].data_type,
                    batch_size.min(4096),
                )
            })
            .collect();
        // Projection must preserve the row set: invalid typed CSV fields reject
        // the whole record even for COUNT(*) with an empty projection.
        let csv_validate = (0..morsel.physical_schema.len())
            .filter(|i| {
                needed_phys.binary_search(i).is_err()
                    && !matches!(
                        morsel.physical_schema.fields[*i].data_type,
                        goose_ir::DataType::Null
                            | goose_ir::DataType::Utf8
                            | goose_ir::DataType::Variant
                    )
            })
            .map(|i| (i, String::new()))
            .collect();
        let strict_inferred_int: Vec<bool> = morsel
            .physical_schema
            .fields
            .iter()
            .enumerate()
            .map(|(phys, field)| {
                matches!(
                    field.data_type,
                    goose_ir::DataType::Int64 | goose_ir::DataType::UInt64
                ) && morsel
                    .options
                    .column_type_override(&field.name, phys)
                    .is_none()
            })
            .collect();
        let json_validate: Vec<_> = (0..morsel.physical_schema.len())
            .filter(|i| {
                needed_phys.binary_search(i).is_err()
                    && !matches!(
                        morsel.physical_schema.fields[*i].data_type,
                        goose_ir::DataType::Null
                            | goose_ir::DataType::Utf8
                            | goose_ir::DataType::Variant
                    )
            })
            .collect();
        let json_fields: Vec<_> = needed_phys.iter().chain(&json_validate).copied().collect();
        let variant_fields = needed_phys
            .iter()
            .map(|phys| {
                morsel
                    .json_variant_fields()
                    .iter()
                    .find(|(index, _)| index == phys)
                    .map(|(_, keys)| keys.as_ref())
            })
            .collect();
        let path_columns = needed_phys
            .iter()
            .enumerate()
            .filter(|(_, phys)| {
                morsel
                    .json_leaves()
                    .iter()
                    .all(|leaf| leaf.output != **phys)
            })
            .filter_map(|(builder, &phys)| {
                Some(PathColumn {
                    builder,
                    phys,
                    value: morsel.physical_hive_values.get(&phys)?,
                    omitted: Vec::new(),
                })
            })
            .collect();
        let json_projection = jsonl::Projection::new(&morsel.physical_schema, &json_fields);
        Ok(Self {
            morsel,
            schema,
            projection,
            needed_phys,
            phys_pos_map,
            extra_leaves,
            value_copies,
            csv_validate,
            strict_inferred_int,
            csv_line: morsel.csv_start_line().map(|line| line.max(1)),
            csv_prev_cr: false,
            json_validate,
            json_projection,
            json_line: 0,
            variant_fields,
            builders,
            path_columns,
            buffered_rows: 0,
            buffered_bytes: 0,
            batch_size: batch_size.max(1),
            batch_bytes,
            emit,
        })
    }

    pub(crate) fn advance_csv_lines(&mut self, bytes: &[u8]) {
        let delta = csv::count_newlines(bytes, &mut self.csv_prev_cr);
        if let Some(line) = &mut self.csv_line {
            *line += delta;
        }
    }

    pub(crate) fn csv_records(
        &mut self,
        data: &[u8],
        fields: &mut CsvRecord,
        columns: &mut Option<CsvColumns>,
    ) -> exn::Result<bool, IoError> {
        let options = &self.morsel.options;
        let delimiter = options.delimiter_for(self.morsel.format);
        if let Some(columns) = columns.as_ref()
            && delimiter.is_ascii()
            && !data.contains(&options.quote)
            && let Ok(text) = std::str::from_utf8(data)
        {
            return csv::plain_records(text, delimiter, |start, ends, bytes| {
                let row_line = self.csv_line;
                if let Some(line) = &mut self.csv_line {
                    *line += 1;
                }
                self.csv_row(
                    ends.len(),
                    |i| {
                        let from = if i == 0 { start } else { ends[i - 1] + 1 };
                        Ok((&text[from..ends[i]], false))
                    },
                    columns,
                    bytes,
                    row_line,
                )
            });
        }
        let track_lines = self.csv_line.is_some();
        let mut cursor = CsvCursor::new(data, delimiter, options);
        cursor.pos = 0; // Framing has already removed the initial file BOM.
        cursor.line = self.csv_line.unwrap_or(1);
        cursor.record_line = cursor.line;
        cursor.line_prev_cr = self.csv_prev_cr;
        let mut start = 0;
        let result = loop {
            match cursor.next_fields(
                fields,
                options.ignore_errors && (columns.is_some() || !options.has_header()),
            ) {
                Ok(false) => break Ok(true),
                Err(err) => {
                    break Err(wrap_csv_error(
                        &self.morsel.file_key,
                        track_lines.then_some(cursor.record_line),
                        err,
                    ));
                }
                Ok(true) => {}
            }
            let row_bytes = cursor.pos - start;
            let row_line = track_lines.then_some(cursor.record_line);
            start = cursor.pos;
            if columns.is_none() {
                *columns = Some(CsvColumns::from_record(
                    data,
                    fields,
                    &self.morsel.physical_schema,
                    options.has_header(),
                    &self.morsel.physical_hive_values,
                )?);
                if options.has_header() {
                    continue;
                }
            }
            match self.csv_row(
                fields.len(),
                |i| Ok((fields.get(data, i)?, fields.quoted(i))),
                columns.as_ref().expect("CSV columns set"),
                row_bytes,
                row_line,
            ) {
                Ok(true) => {}
                other => break other,
            }
        };
        if track_lines {
            self.csv_line = Some(cursor.line);
        }
        self.csv_prev_cr = cursor.line_prev_cr;
        result
    }

    /// `field` yields the text of a field and whether it was quoted.
    fn csv_row<'r>(
        &mut self,
        count: usize,
        field: impl Fn(usize) -> exn::Result<(&'r str, bool), IoError>,
        columns: &CsvColumns,
        bytes: usize,
        row_line: Option<usize>,
    ) -> exn::Result<bool, IoError> {
        let opts = &self.morsel.options;
        if count == 1
            && columns.count > 1
            && field(0).map_err(|err| wrap_csv_error(&self.morsel.file_key, row_line, err))?
                == ("", false)
        {
            return Ok(true);
        }
        if count > columns.count || (!opts.null_padding && count < columns.count) {
            if opts.ignore_errors {
                return Ok(true);
            }
            exn::bail!(IoError::data_corruption(format_csv_error(
                &self.morsel.file_key,
                row_line,
                &format!("record has {} columns, expected {}", count, columns.count),
            )));
        }
        for (phys, previous) in &mut self.csv_validate {
            let phys = *phys;
            if let Some(pos) = columns.positions[phys].filter(|&i| i < count) {
                let (raw, _) = field(pos)
                    .map_err(|err| wrap_csv_error(&self.morsel.file_key, row_line, err))?;
                let dt = &self.morsel.physical_schema.fields[phys].data_type;
                // Dates and timestamps commonly repeat within a file. Reuse only a
                // successful validation, and bound the space retained per column.
                let cacheable = matches!(
                    dt,
                    goose_ir::DataType::Date32 | goose_ir::DataType::TimestampMicros
                ) && !raw.is_empty()
                    && raw.len() <= 64;
                if (cacheable && raw == previous) || infer::csv_value_fits(raw.as_bytes(), dt) {
                    continue;
                }
                let strict_col = self.strict_inferred_int[phys]
                    .then_some(self.morsel.physical_schema.fields[phys].name.as_str());
                match infer::csv_word_with_column(raw, dt, opts, strict_col, None) {
                    Err(_) if opts.ignore_errors => return Ok(true),
                    Err(err) => {
                        return Err(wrap_csv_error(&self.morsel.file_key, row_line, err));
                    }
                    Ok(_) => {}
                }
                if cacheable {
                    previous.clear();
                    previous.push_str(raw);
                }
            }
        }
        if !self.reserve_row(bytes)? {
            return Ok(false);
        }
        for (&phys, builder) in self.needed_phys.iter().zip(&mut self.builders) {
            let raw = columns.positions[phys]
                .filter(|&i| i < count)
                .map(&field)
                .transpose()
                .map_err(|err| wrap_csv_error(&self.morsel.file_key, row_line, err))?;
            let dt = &self.morsel.physical_schema.fields[phys].data_type;
            let (raw, quoted) = raw.unzip();
            let strict_col = self.strict_inferred_int[phys]
                .then_some(self.morsel.physical_schema.fields[phys].name.as_str());
            if let Err(error) = builder.csv(raw, quoted == Some(true), dt, opts, strict_col) {
                if opts.ignore_errors && error.code == goose_ir::ErrorCode::DataCorruption {
                    self.rollback_row();
                    return Ok(true);
                }
                return Err(wrap_csv_error(&self.morsel.file_key, row_line, error));
            }
        }
        for column in &mut self.path_columns {
            let present = columns.positions[column.phys].is_some_and(|i| i < count);
            column.omitted.push(!present);
        }
        self.finish_row(bytes)
    }

    pub(crate) fn json_records(&mut self, records: &[u8]) -> exn::Result<bool, IoError> {
        let mut lines = crate::text_source::jsonl_records(records);
        // Deferred scans have already consumed the prefix before buffering records.
        if self.morsel.stripe_idx == 0 && self.morsel.buffered_text.is_none() {
            for _ in 0..self.morsel.options.skip_leading_records {
                if !lines.any(|r| !r.trim_ascii().is_empty()) {
                    return Ok(true);
                }
            }
        }
        self.json_lines(lines.map(|raw| (raw.len(), std::str::from_utf8(raw))))
    }

    pub(crate) fn json_lines<'r>(
        &mut self,
        lines: impl Iterator<Item = (usize, Result<&'r str, std::str::Utf8Error>)>,
    ) -> exn::Result<bool, IoError> {
        let mut cells: Vec<_> = (0..self.json_projection.cells)
            .map(|_| jsonl::Cell::default())
            .collect();
        let mut lower = String::new();
        let ignore = self.morsel.options.ignore_errors;
        let track_lines = self.morsel.stripe_idx == 0 && self.morsel.byte_start == 0;
        'records: for (len, line) in lines {
            self.json_line += 1;
            let line_number = track_lines.then_some(self.json_line);
            if line.is_ok_and(|s| s.as_bytes().iter().all(u8::is_ascii_whitespace)) {
                continue;
            }
            if len > MAX_TEXT_RECORD_BYTES {
                let msg = match line_number {
                    Some(n) => format!("JSONL record at line {n} exceeds the size limit"),
                    None => "JSONL record exceeds the size limit".to_owned(),
                };
                exn::bail!(IoError::data_corruption(msg));
            }
            let line = match line {
                Ok(line) => line,
                Err(_) if ignore => continue,
                Err(e) => {
                    let msg = match line_number {
                        Some(n) => format!("Invalid JSONL text at line {n}: {e}"),
                        None => format!("Invalid JSONL text: {e}"),
                    };
                    exn::bail!(IoError::data_corruption(msg));
                }
            };
            match self
                .json_projection
                .read_at(line, line_number, &mut cells, &mut lower)
            {
                Err(_) if ignore => continue,
                result => result?,
            }
            for (&phys, cell) in self
                .json_validate
                .iter()
                .zip(&cells[self.needed_phys.len()..])
            {
                if let Some(raw) = cell.get() {
                    let dt = &self.morsel.physical_schema.fields[phys].data_type;
                    let result = infer::json_word(raw.get(), dt, None);
                    match result {
                        Err(_) if ignore => continue 'records,
                        result => {
                            result?;
                        }
                    }
                }
            }
            let bytes = line.len();
            if !self.reserve_row(bytes)? {
                return Ok(false);
            }
            for (((&phys, builder), cell), fields) in self
                .needed_phys
                .iter()
                .zip(&mut self.builders)
                .zip(&cells)
                .zip(&self.variant_fields)
            {
                let dt = &self.morsel.physical_schema.fields[phys].data_type;
                if let Err(error) = builder.json(cell.get(), dt, *fields) {
                    if ignore && error.code == goose_ir::ErrorCode::DataCorruption {
                        self.rollback_row();
                        continue 'records;
                    }
                    return Err(error);
                }
            }
            for column in &mut self.path_columns {
                column.omitted.push(cells[column.builder].get().is_none());
            }
            if !self.finish_row(bytes)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // A malformed value can follow fields already appended by the same record.
    fn rollback_row(&mut self) {
        for column in &mut self.builders {
            column.truncate(self.buffered_rows);
        }
    }

    fn row_bytes(&self, bytes: usize) -> usize {
        bytes.saturating_mul(self.value_copies).saturating_add(
            (self.needed_phys.len() + self.extra_leaves.len()) * std::mem::size_of::<ScalarValue>(),
        )
    }

    fn reserve_row(&mut self, bytes: usize) -> exn::Result<bool, IoError> {
        if self.buffered_bytes.saturating_add(self.row_bytes(bytes)) > self.batch_bytes {
            self.flush()
        } else {
            Ok(true)
        }
    }

    fn finish_row(&mut self, bytes: usize) -> exn::Result<bool, IoError> {
        let bytes = self.row_bytes(bytes);
        self.buffered_rows += 1;
        self.buffered_bytes = self.buffered_bytes.saturating_add(bytes);
        if self.buffered_rows == self.batch_size {
            self.flush()
        } else {
            Ok(true)
        }
    }

    pub(crate) fn flush(&mut self) -> exn::Result<bool, IoError> {
        if self.buffered_rows == 0 {
            return Ok(true);
        }
        let out_schema = &self.schema;
        let proj_indices = &self.projection;
        let phys_pos_map = &self.phys_pos_map;
        let builders = &mut self.builders;
        let hive_values = &self.morsel.hive_values;
        let phys_len = self.morsel.physical_schema.len();
        let num_rows = self.buffered_rows;
        let mut columns: Vec<Vector> = Vec::with_capacity(proj_indices.len());
        let mut built = vec![None::<Vector>; builders.len()];
        for (out_idx, &col_idx) in proj_indices.iter().enumerate() {
            let dt = &out_schema.fields[out_idx].data_type;
            if col_idx < phys_len {
                let b_idx = phys_pos_map[&col_idx];
                if built[b_idx].is_none() {
                    let mut values = builders[b_idx].take(dt, num_rows.min(4096));
                    if let Some(column) = self.path_columns.iter_mut().find(|c| c.builder == b_idx)
                    {
                        let omitted = std::mem::take(&mut column.omitted);
                        values = with_path_value(
                            self.morsel,
                            column.phys,
                            column.value,
                            &omitted,
                            values,
                        )?;
                    }
                    if !out_schema.fields[out_idx].nullable
                        && (values
                            .null_bitmap()
                            .is_some_and(|valid| valid.count_ones() != values.len())
                            || matches!(values.get_scalar(0), ScalarValue::Null(_)))
                    {
                        exn::bail!(IoError::data_corruption(format!(
                            "Null in non-nullable column '{}'",
                            out_schema.fields[out_idx].name
                        )));
                    }
                    built[b_idx] = Some(values);
                }
                columns.push(built[b_idx].as_ref().expect("batch column built").clone());
            } else {
                let h_idx = col_idx - phys_len;
                let sv = hive_values
                    .get(h_idx)
                    .cloned()
                    .unwrap_or_else(|| ScalarValue::Null(dt.clone()));
                columns.push(Vector::Constant(ConstantVector::new(sv, num_rows)));
            }
        }
        for &(phys, leaf) in &self.extra_leaves {
            let dt = &out_schema.field(columns.len()).data_type;
            columns.push(builders[phys_pos_map[&phys]].take_leaf(leaf, dt, num_rows.min(4096)));
        }
        let batch = RowVector::new_with_rows(Arc::clone(out_schema), columns, num_rows)
            .map_err(IoError::from_vector)?;
        self.buffered_rows = 0;
        self.buffered_bytes = 0;
        (self.emit)(batch)
    }
}

/// Fills the records that leave out a partition column from the path of the file. A record that
/// states another value contradicts its path, which pruning relies on.
fn with_path_value(
    morsel: &TextMorsel,
    phys: usize,
    value: &ScalarValue,
    omitted: &[bool],
    values: Vector,
) -> exn::Result<Vector, IoError> {
    if omitted.iter().all(|&omitted| omitted) {
        return Ok(Vector::Constant(ConstantVector::new(
            value.clone(),
            omitted.len(),
        )));
    }
    let field = &morsel.physical_schema.fields[phys];
    // A Variant keeps the JSON type of the record, which a path cannot express.
    let comparable =
        field.data_type != goose_ir::DataType::Variant && !morsel.options.ignore_errors;
    if comparable
        && let Some((_, conflict)) = omitted
            .iter()
            .enumerate()
            .filter(|(_, omitted)| !**omitted)
            .map(|(row, _)| (row, values.get_scalar(row)))
            .find(|(_, found)| found != value)
    {
        exn::bail!(IoError::data_corruption(format!(
            "Partition value conflict in '{}': path expects '{}' = {value} but a record contains {conflict}",
            crate::redact_uri(&morsel.file_key),
            field.name
        )));
    }
    if !omitted.contains(&true) {
        return Ok(values);
    }
    let merged: Vec<ScalarValue> = omitted
        .iter()
        .enumerate()
        .map(|(row, &omitted)| {
            if omitted {
                value.clone()
            } else {
                values.get_scalar(row)
            }
        })
        .collect();
    Vector::from_scalars(&field.data_type, &merged).map_err(IoError::from_vector)
}
