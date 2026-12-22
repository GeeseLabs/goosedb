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

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::types::cmp_i64_f64;
use goose_ir::types::cmp_u64_f64;
use goose_ir::types::parse_cast_bool;
use goose_ir::types::parse_date32;
use goose_ir::types::parse_iso_timestamp_micros;
use goose_vector::RowVector;
use serde::Deserialize;
use serde::Serialize;

use super::CHUNK_ROWS;
use super::results::PageError;
use super::results::ResultData;
use crate::ControlError;

const MAX_RESULT_FILTERS: usize = 64;
pub const MAX_VIEW_CACHE_ENTRIES: usize = 16;
const MICROS_PER_DAY_I64: i64 = 86_400_000_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    Asc,
    Desc,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ResultFilterOp {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
    Contains,
    IsNull,
    IsNotNull,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ResultSortSpec {
    #[serde(default)]
    pub column_index: Option<usize>,
    #[serde(default)]
    pub column: Option<String>,
    pub direction: SortDirection,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ResultFilterSpec {
    #[serde(default)]
    pub column_index: Option<usize>,
    #[serde(default)]
    pub column: Option<String>,
    pub op: ResultFilterOp,
    #[serde(default)]
    pub value: Option<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
pub struct ResultQueryRequest {
    #[serde(default)]
    pub offset: Option<usize>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub sort: Option<ResultSortSpec>,
    #[serde(default)]
    pub filters: Vec<ResultFilterSpec>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ViewCacheKey {
    pub job_id: String,
    pub filters: Vec<(usize, ResultFilterOp, Option<String>)>,
    pub sort: Option<(usize, SortDirection)>,
}

pub struct CachedView {
    pub key: ViewCacheKey,
    pub schema: Arc<Schema>,
    pub batches: Arc<Vec<RowVector>>,
    pub total_rows: usize,
    pub bytes: usize,
}

pub struct ViewCache {
    entries: VecDeque<CachedView>,
    bytes: usize,
    max_entries: usize,
    max_bytes: usize,
}

impl ViewCache {
    pub fn new(max_entries: usize, max_bytes: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            bytes: 0,
            max_entries,
            max_bytes,
        }
    }

    pub fn get(&mut self, key: &ViewCacheKey) -> Option<(Arc<Schema>, Arc<Vec<RowVector>>, usize)> {
        let pos = self.entries.iter().position(|e| &e.key == key)?;
        let entry = self.entries.remove(pos)?;
        let result = (
            Arc::clone(&entry.schema),
            Arc::clone(&entry.batches),
            entry.total_rows,
        );
        self.entries.push_back(entry);
        Some(result)
    }

    pub fn insert(&mut self, entry: CachedView) {
        if entry.bytes > self.max_bytes || self.max_entries == 0 {
            return;
        }
        if let Some(pos) = self.entries.iter().position(|e| e.key == entry.key)
            && let Some(old) = self.entries.remove(pos)
        {
            self.bytes = self.bytes.saturating_sub(old.bytes);
        }
        while !self.entries.is_empty()
            && (self.bytes.saturating_add(entry.bytes) > self.max_bytes
                || self.entries.len() >= self.max_entries)
        {
            if let Some(evicted) = self.entries.pop_front() {
                self.bytes = self.bytes.saturating_sub(evicted.bytes);
            }
        }
        self.bytes = self.bytes.saturating_add(entry.bytes);
        self.entries.push_back(entry);
    }

    pub fn remove_job(&mut self, job_id: &str) {
        self.retain_jobs(|id| id != job_id);
    }

    pub(super) fn retain_jobs(&mut self, mut keep: impl FnMut(&str) -> bool) {
        self.entries.retain(|e| keep(&e.key.job_id));
        self.bytes = self
            .entries
            .iter()
            .fold(0usize, |acc, e| acc.saturating_add(e.bytes));
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn bytes(&self) -> usize {
        self.bytes
    }
}

enum CompiledValue {
    SignedInt(i128),
    Float(f64),
    Decimal { coeff: i128, scale: i8 },
    Scalar(ScalarValue),
    ContainsLower(String),
    BinaryHex(String),
    VariantText(String),
    NullOnly,
}

struct CompiledFilter {
    column_index: usize,
    op: ResultFilterOp,
    value: Option<CompiledValue>,
}

struct CompiledSort {
    column_index: usize,
    direction: SortDirection,
}

pub struct CompiledView {
    pub(super) cache_key: ViewCacheKey,
    filters: Vec<CompiledFilter>,
    sort: Option<CompiledSort>,
}

fn resolve_column_index(
    schema: &Schema,
    column_index: Option<usize>,
    column: Option<&str>,
    context: &str,
) -> exn::Result<usize, ControlError> {
    if let Some(idx) = column_index {
        if idx >= schema.fields.len() {
            exn::bail!(ControlError::invalid_sql(format!(
                "{context} column index {idx} is out of bounds (schema has {} columns)",
                schema.fields.len()
            )));
        }
        return Ok(idx);
    }
    let Some(name) = column else {
        exn::bail!(ControlError::invalid_sql(format!(
            "{context} must specify column_index or column"
        )));
    };
    let mut matches = schema
        .fields
        .iter()
        .enumerate()
        .filter_map(|(i, f)| (f.name == name).then_some(i));
    let Some(first) = matches.next() else {
        exn::bail!(ControlError::invalid_sql(format!(
            "Unknown {context} column \"{name}\""
        )));
    };
    if matches.next().is_some() {
        exn::bail!(ControlError::invalid_sql(format!(
            "Ambiguous {context} column \"{name}\"; specify column_index"
        )));
    }
    Ok(first)
}

fn decimal_fractional_digits(text: &str) -> Option<i8> {
    let (mantissa, exponent) = match text.split_once(['e', 'E']) {
        Some((mantissa, exp)) => (mantissa, exp.parse::<i64>().ok()?),
        None => (text, 0),
    };
    let fraction = mantissa
        .split_once('.')
        .map_or(0, |(_, digits)| digits.len());
    let trailing = mantissa
        .bytes()
        .rev()
        .filter(|&b| b != b'.')
        .take_while(|&b| b == b'0')
        .count();
    let scale = (fraction as i64 - trailing as i64)
        .saturating_sub(exponent)
        .max(0);
    (scale <= 38).then_some(scale as i8)
}

fn compile_filter_value(
    col_name: &str,
    dt: &DataType,
    op: ResultFilterOp,
    raw: Option<&str>,
) -> exn::Result<Option<CompiledValue>, ControlError> {
    if matches!(op, ResultFilterOp::IsNull | ResultFilterOp::IsNotNull) {
        return Ok(None);
    }
    let Some(val) = raw else {
        exn::bail!(ControlError::invalid_sql(format!(
            "Filter on column \"{col_name}\" requires a value"
        )));
    };
    if op == ResultFilterOp::Contains {
        return Ok(Some(CompiledValue::ContainsLower(val.to_lowercase())));
    }
    let trimmed = val.trim();
    let compiled = match dt {
        DataType::Utf8 => CompiledValue::Scalar(ScalarValue::Utf8(val.to_owned())),
        DataType::Boolean => {
            let b = parse_cast_bool(trimmed, "filter value").map_err(|_| {
                ControlError::invalid_sql(format!(
                    "Invalid Boolean filter value '{val}' for column \"{col_name}\" (expected true/false)"
                ))
            })?;
            CompiledValue::Scalar(ScalarValue::Boolean(b))
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => {
            if let Ok(n) = trimmed.parse::<i128>() {
                CompiledValue::SignedInt(n)
            } else if let Ok(f) = trimmed.parse::<f64>() {
                if !f.is_finite() {
                    exn::bail!(ControlError::invalid_sql(format!(
                        "Invalid numeric filter value '{val}' for column \"{col_name}\""
                    )));
                }
                CompiledValue::Float(f)
            } else {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Invalid numeric filter value '{val}' for column \"{col_name}\""
                )));
            }
        }
        DataType::Float32 | DataType::Float64 => {
            let Ok(f) = trimmed.parse::<f64>() else {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Invalid floating-point filter value '{val}' for column \"{col_name}\""
                )));
            };
            if !f.is_finite() {
                exn::bail!(ControlError::invalid_sql(format!(
                    "Invalid floating-point filter value '{val}' for column \"{col_name}\""
                )));
            }
            CompiledValue::Float(f)
        }
        DataType::Decimal(..) => {
            let invalid = || {
                ControlError::invalid_sql(format!(
                    "Invalid decimal filter value '{val}' for column \"{col_name}\""
                ))
            };
            let scale = decimal_fractional_digits(trimmed).ok_or_else(invalid)?;
            let coeff =
                goose_ir::decimal::parse_coefficient(trimmed, 38, scale).map_err(|_| invalid())?;
            CompiledValue::Decimal { coeff, scale }
        }
        DataType::Date32 => {
            let days = parse_date32(trimmed).map_err(|_| {
                ControlError::invalid_sql(format!(
                    "Invalid date filter value '{val}' for column \"{col_name}\" (expected YYYY-MM-DD)"
                ))
            })?;
            CompiledValue::Scalar(ScalarValue::Date32(days))
        }
        DataType::TimestampMicros => {
            let us = parse_iso_timestamp_micros(trimmed)
                .or_else(|_| {
                    parse_date32(trimmed).map(|days| i64::from(days) * MICROS_PER_DAY_I64)
                })
                .map_err(|_| {
                    ControlError::invalid_sql(format!(
                        "Invalid timestamp filter value '{val}' for column \"{col_name}\" (expected ISO-8601 date or timestamp)"
                    ))
                })?;
            CompiledValue::Scalar(ScalarValue::TimestampMicros(us))
        }
        DataType::Binary => {
            let hex = trimmed
                .strip_prefix("\\x")
                .or_else(|| trimmed.strip_prefix("0x"))
                .or_else(|| trimmed.strip_prefix("0X"))
                .unwrap_or(trimmed)
                .to_ascii_lowercase();
            CompiledValue::BinaryHex(hex)
        }
        DataType::Variant => CompiledValue::VariantText(val.to_owned()),
        DataType::Null => CompiledValue::NullOnly,
        _ => exn::bail!(ControlError::invalid_sql(format!(
            "Unsupported filter type {dt} for column \"{col_name}\""
        ))),
    };
    Ok(Some(compiled))
}

pub fn compile_view(
    job_id: &str,
    schema: &Schema,
    filters: &[ResultFilterSpec],
    sort: Option<&ResultSortSpec>,
) -> exn::Result<CompiledView, ControlError> {
    if filters.len() > MAX_RESULT_FILTERS {
        exn::bail!(ControlError::invalid_sql(format!(
            "Too many result filters ({}); maximum is {MAX_RESULT_FILTERS}",
            filters.len()
        )));
    }
    let mut compiled_filters = Vec::with_capacity(filters.len());
    let mut key_filters = Vec::with_capacity(filters.len());
    for filter in filters {
        let idx = resolve_column_index(
            schema,
            filter.column_index,
            filter.column.as_deref(),
            "filter",
        )?;
        let field = &schema.fields[idx];
        let value = compile_filter_value(
            &field.name,
            &field.data_type,
            filter.op,
            filter.value.as_deref(),
        )?;
        let key_value = if matches!(
            filter.op,
            ResultFilterOp::IsNull | ResultFilterOp::IsNotNull
        ) {
            None
        } else {
            filter.value.clone()
        };
        compiled_filters.push(CompiledFilter {
            column_index: idx,
            op: filter.op,
            value,
        });
        key_filters.push((idx, filter.op, key_value));
    }

    let compiled_sort = match sort {
        Some(spec) => {
            let idx =
                resolve_column_index(schema, spec.column_index, spec.column.as_deref(), "sort")?;
            Some(CompiledSort {
                column_index: idx,
                direction: spec.direction,
            })
        }
        None => None,
    };

    let key_sort = compiled_sort
        .as_ref()
        .map(|s| (s.column_index, s.direction));
    Ok(CompiledView {
        cache_key: ViewCacheKey {
            job_id: job_id.into(),
            filters: key_filters,
            sort: key_sort,
        },
        filters: compiled_filters,
        sort: compiled_sort,
    })
}

fn scalar_display_text(val: &ScalarValue) -> String {
    match val {
        ScalarValue::Utf8(s) => s.clone(),
        ScalarValue::Boolean(b) => b.to_string(),
        ScalarValue::Binary(_) => val.to_string().trim_start_matches("\\x").to_owned(),
        other => other.to_string(),
    }
}

fn compare_cell(cell: &ScalarValue, target: &CompiledValue) -> Option<Ordering> {
    if matches!(cell, ScalarValue::Null(_)) {
        return None;
    }
    match target {
        CompiledValue::SignedInt(rhs) => {
            let lhs: i128 = match cell {
                ScalarValue::Int8(v) => i128::from(*v),
                ScalarValue::Int16(v) => i128::from(*v),
                ScalarValue::Int32(v) => i128::from(*v),
                ScalarValue::Int64(v) => i128::from(*v),
                ScalarValue::UInt8(v) => i128::from(*v),
                ScalarValue::UInt16(v) => i128::from(*v),
                ScalarValue::UInt32(v) => i128::from(*v),
                ScalarValue::UInt64(v) => i128::from(*v),
                _ => return None,
            };
            Some(lhs.cmp(rhs))
        }
        CompiledValue::Float(rhs) => match cell {
            ScalarValue::Int8(v) => cmp_i64_f64(i64::from(*v), *rhs),
            ScalarValue::Int16(v) => cmp_i64_f64(i64::from(*v), *rhs),
            ScalarValue::Int32(v) => cmp_i64_f64(i64::from(*v), *rhs),
            ScalarValue::Int64(v) => cmp_i64_f64(*v, *rhs),
            ScalarValue::UInt8(v) => cmp_u64_f64(u64::from(*v), *rhs),
            ScalarValue::UInt16(v) => cmp_u64_f64(u64::from(*v), *rhs),
            ScalarValue::UInt32(v) => cmp_u64_f64(u64::from(*v), *rhs),
            ScalarValue::UInt64(v) => cmp_u64_f64(*v, *rhs),
            ScalarValue::Float32(v) => f64::from(*v).partial_cmp(rhs),
            ScalarValue::Float64(v) => v.partial_cmp(rhs),
            _ => None,
        },
        CompiledValue::Decimal { coeff, scale } => match cell {
            ScalarValue::Decimal128(v, _, s) => {
                Some(goose_ir::decimal::compare(*v, *s, *coeff, *scale))
            }
            _ => None,
        },
        CompiledValue::Scalar(rhs) => Some(cell.cmp(rhs)),
        CompiledValue::BinaryHex(rhs) => {
            let lhs = scalar_display_text(cell).to_ascii_lowercase();
            Some(lhs.cmp(rhs))
        }
        CompiledValue::VariantText(rhs) => {
            let lhs = scalar_display_text(cell);
            Some(lhs.cmp(rhs))
        }
        CompiledValue::ContainsLower(_) | CompiledValue::NullOnly => None,
    }
}

fn matches_filter(cell: &ScalarValue, filter: &CompiledFilter) -> bool {
    match filter.op {
        ResultFilterOp::IsNull => matches!(cell, ScalarValue::Null(_)),
        ResultFilterOp::IsNotNull => !matches!(cell, ScalarValue::Null(_)),
        ResultFilterOp::Contains => {
            if matches!(cell, ScalarValue::Null(_)) {
                return false;
            }
            let Some(CompiledValue::ContainsLower(needle)) = filter.value.as_ref() else {
                return false;
            };
            scalar_display_text(cell).to_lowercase().contains(needle)
        }
        ResultFilterOp::Eq
        | ResultFilterOp::Neq
        | ResultFilterOp::Gt
        | ResultFilterOp::Gte
        | ResultFilterOp::Lt
        | ResultFilterOp::Lte => {
            let Some(target) = filter.value.as_ref() else {
                return false;
            };
            let Some(ord) = compare_cell(cell, target) else {
                return false;
            };
            match filter.op {
                ResultFilterOp::Eq => ord == Ordering::Equal,
                ResultFilterOp::Neq => ord != Ordering::Equal,
                ResultFilterOp::Gt => ord == Ordering::Greater,
                ResultFilterOp::Gte => ord != Ordering::Less,
                ResultFilterOp::Lt => ord == Ordering::Less,
                ResultFilterOp::Lte => ord != Ordering::Greater,
                _ => unreachable!(),
            }
        }
    }
}

fn cmp_sort_scalars(a: &ScalarValue, b: &ScalarValue, direction: SortDirection) -> Ordering {
    match (
        matches!(a, ScalarValue::Null(_)),
        matches!(b, ScalarValue::Null(_)),
    ) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater, // NULLS LAST
        (false, true) => Ordering::Less,    // NULLS LAST
        (false, false) => {
            let ord = a.cmp(b);
            match direction {
                SortDirection::Asc => ord,
                SortDirection::Desc => ord.reverse(),
            }
        }
    }
}

pub struct MaterializedView {
    pub(super) schema: Arc<Schema>,
    pub(super) batches: Arc<Vec<RowVector>>,
    pub(super) total_rows: usize,
    pub(super) bytes: usize,
}

pub fn execute_view(
    data: ResultData,
    compiled: &CompiledView,
    source_total_rows: usize,
    source_bytes: Option<usize>,
    max_rows: usize,
    max_bytes: usize,
) -> exn::Result<MaterializedView, ControlError> {
    if source_total_rows > max_rows {
        exn::bail!(ControlError::invalid_sql(format!(
            "Result has {source_total_rows} rows, which exceeds the server-side sort/filter row limit ({max_rows} rows). Add a LIMIT or filter in SQL, or raise --max-cell-input-rows."
        )));
    }
    let estimated_bytes = source_bytes.or_else(|| data.actual_bytes());
    if let Some(bytes) = estimated_bytes
        && bytes > max_bytes
    {
        exn::bail!(ControlError::invalid_sql(format!(
            "Result size ({bytes} bytes) exceeds the server-side sort/filter byte limit ({max_bytes} bytes). Add a LIMIT or filter in SQL, or raise --max-cell-input-bytes."
        )));
    }

    let schema = Arc::clone(&data.schema);
    let mut filtered_batches: Vec<RowVector> = Vec::new();
    let mut scanned_rows = 0usize;
    let mut scanned_bytes = 0usize;
    let mut matched_rows = 0usize;
    let mut limit_err: Option<ControlError> = None;

    let visit_res = data.visit(0, usize::MAX, |batch| {
        if limit_err.is_some() {
            return Err(PageError::Io(String::new()));
        }
        scanned_rows = scanned_rows.saturating_add(batch.num_rows);
        scanned_bytes = scanned_bytes.saturating_add(batch.approx_memory_bytes());
        if scanned_rows > max_rows {
            limit_err = Some(ControlError::invalid_sql(format!(
                "Result has {scanned_rows}+ rows, which exceeds the server-side sort/filter row limit ({max_rows} rows). Add a LIMIT or filter in SQL, or raise --max-cell-input-rows."
            )));
            return Err(PageError::Io(String::new()));
        }
        if scanned_bytes > max_bytes {
            limit_err = Some(ControlError::invalid_sql(format!(
                "Result size ({scanned_bytes}+ bytes) exceeds the server-side sort/filter byte limit ({max_bytes} bytes). Add a LIMIT or filter in SQL, or raise --max-cell-input-bytes."
            )));
            return Err(PageError::Io(String::new()));
        }
        if compiled.filters.is_empty() {
            matched_rows = matched_rows.saturating_add(batch.num_rows);
            filtered_batches.push(batch);
            return Ok(());
        }
        let mut keep = Vec::new();
        for row in 0..batch.num_rows {
            let mut ok = true;
            for filter in &compiled.filters {
                let Some(vec) = batch.columns.get(filter.column_index) else {
                    ok = false;
                    break;
                };
                let val = vec.get_scalar(row);
                if !matches_filter(&val, filter) {
                    ok = false;
                    break;
                }
            }
            if ok {
                keep.push(row as u32);
            }
        }
        if !keep.is_empty() {
            matched_rows = matched_rows.saturating_add(keep.len());
            filtered_batches.push(batch.take(&keep));
        }
        Ok(())
    });

    if let Some(err) = limit_err {
        return Err(err.into());
    }
    visit_res.map_err(ControlError::from)?;

    let final_batches = if let Some(sort) = &compiled.sort {
        if matched_rows <= 1 {
            filtered_batches
        } else {
            let combined =
                RowVector::concat(Arc::clone(&schema), &filtered_batches).map_err(|e| {
                    ControlError::internal(format!("Failed to combine result batches: {e}"))
                })?;
            let sort_col = combined.columns.get(sort.column_index).ok_or_else(|| {
                ControlError::internal("Sort column index out of bounds in result batch")
            })?;
            let keys: Vec<ScalarValue> = (0..combined.num_rows)
                .map(|row| sort_col.get_scalar(row))
                .collect();
            let mut indices: Vec<u32> = (0..combined.num_rows as u32).collect();
            indices.sort_by(|&a, &b| {
                cmp_sort_scalars(&keys[a as usize], &keys[b as usize], sort.direction)
                    .then_with(|| a.cmp(&b))
            });
            let mut out = Vec::with_capacity(indices.len().div_ceil(CHUNK_ROWS));
            for chunk in indices.chunks(CHUNK_ROWS) {
                out.push(combined.take(chunk));
            }
            out
        }
    } else {
        filtered_batches
    };

    let bytes = final_batches
        .iter()
        .fold(0usize, |acc, b| acc.saturating_add(b.approx_memory_bytes()));

    Ok(MaterializedView {
        schema,
        batches: Arc::new(final_batches),
        total_rows: matched_rows,
        bytes,
    })
}
