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

use arrow_schema::DataType;
use arrow_schema::SchemaRef;
use arrow_schema::TimeUnit;
use goose_vector::IoError;
use parquet::arrow::arrow_reader::RowSelector;
use parquet::column::reader::ColumnReader;
use parquet::file::reader::RowGroupReader;

/// The Arrow structural decoder uses a wrapping INT96-to-nanos conversion. Validate
/// the selected physical values before reading them through that decoder.
pub(super) fn validate_selected(
    row_group: &dyn RowGroupReader,
    schema: &SchemaRef,
    leaves: &[usize],
    selectors: &[RowSelector],
) -> exn::Result<(), IoError> {
    if leaves.is_empty() {
        return Ok(());
    }
    let mut arrow_leaves = Vec::new();
    for field in schema.fields() {
        collect_arrow_leaves(field.data_type(), &mut arrow_leaves);
    }
    for &index in leaves {
        if arrow_leaves.len() != row_group.metadata().num_columns()
            || !matches!(
                arrow_leaves.get(index),
                Some(DataType::Timestamp(TimeUnit::Nanosecond, _))
            )
        {
            exn::bail!(IoError::data_corruption(
                "Unsupported nested Parquet INT96 Arrow timestamp representation"
            ));
        }
        let meta = row_group.metadata().column(index).column_descr();
        let column = crate::decoder::fallback::open_rg_column_reader(row_group, index)?;
        let ColumnReader::Int96ColumnReader(mut column) = column else {
            exn::bail!(IoError::data_corruption(
                "Invalid nested Parquet INT96 column storage"
            ));
        };
        let mut values = Vec::new();
        let mut definitions = Vec::new();
        let mut repetitions = Vec::new();
        // Skip whole records so repeated leaves and null parents stay aligned.
        let mut runs = selectors.iter();
        let mut remaining = 0usize;
        loop {
            if remaining == 0 {
                let Some(run) = runs.next() else { break };
                if run.skip {
                    if column
                        .skip_records(run.row_count)
                        .map_err(crate::parquet_error_to_io)?
                        != run.row_count
                    {
                        exn::bail!(IoError::data_corruption(
                            "Truncated nested Parquet INT96 column"
                        ));
                    }
                    continue;
                }
                remaining = run.row_count;
            }
            values.clear();
            definitions.clear();
            repetitions.clear();
            let (records, _, _) = column
                .read_records(
                    remaining.min(1024),
                    (meta.max_def_level() > 0).then_some(&mut definitions),
                    (meta.max_rep_level() > 0).then_some(&mut repetitions),
                    &mut values,
                )
                .map_err(crate::parquet_error_to_io)?;
            if records == 0 {
                exn::bail!(IoError::data_corruption(
                    "Truncated nested Parquet INT96 column"
                ));
            }
            remaining -= records;
            for value in &values {
                let words = value.data();
                let time = (u64::from(words[1]) << 32) | u64::from(words[0]);
                const NANOS_PER_DAY: u64 = 86_400_000_000_000;
                if time >= NANOS_PER_DAY {
                    exn::bail!(IoError::data_corruption(
                        "Invalid Parquet INT96 nanoseconds since midnight"
                    ));
                }
                let absolute = (i128::from(words[2] as i32) - 2_440_588)
                    * i128::from(NANOS_PER_DAY)
                    + i128::from(time);
                if i64::try_from(absolute).is_err() {
                    exn::bail!(IoError::overflow(
                        "Nested Parquet INT96 timestamp exceeds Arrow nanosecond range"
                    ));
                }
            }
        }
    }
    Ok(())
}

fn collect_arrow_leaves<'a>(data_type: &'a DataType, out: &mut Vec<&'a DataType>) {
    match data_type {
        DataType::Struct(fields) => {
            for field in fields {
                collect_arrow_leaves(field.data_type(), out);
            }
        }
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => collect_arrow_leaves(field.data_type(), out),
        DataType::Dictionary(_, inner) => collect_arrow_leaves(inner, out),
        _ => out.push(data_type),
    }
}
