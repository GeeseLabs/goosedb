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

use std::fmt::Write as _;

use fastant::Instant;
use goose_dataframe::QueryStream;
use goose_exec::ExecutionProfile;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::Xxh3_64;
use goose_test_utils::comparison::Comparison;
use goose_test_utils::comparison::FloatIdentity;
use goose_test_utils::comparison::compare_values;
use goose_test_utils::fixtures::plan_is_ordered;
use goose_vector::RowVector;
use serde::Deserialize;
use serde::Serialize;

use crate::BenchError;
use crate::suite::FloatTolerance;
use crate::suite::WorkloadDef;
use crate::suite::WorkloadResult;
use crate::suite::workloads::bounded_columns;

const MAX_RESULT_FLOATS: usize = 65_536;
const MAX_REPORT_FLOATS: usize = 4_096;

/// Hash used for the canonical, length-delimited result cells in this report.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub enum ChecksumAlgorithm {
    #[serde(rename = "xxh3-64")]
    Xxh3_64,
}

/// A finite value of a bounded float column, kept outside the exact checksum.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(untagged)]
pub enum FloatCell {
    Float64 { f64: f64 },
    Float32 { f32: f32 },
}

impl FloatCell {
    fn scalar(self) -> ScalarValue {
        match self {
            Self::Float64 { f64 } => ScalarValue::Float64(f64),
            Self::Float32 { f32 } => ScalarValue::Float32(f32),
        }
    }
}

/// Pairs the bounded cells of two results in order. Both must have the same type and agree
/// under `comparison`.
fn float_cells_agree(a: &[FloatCell], b: &[FloatCell], comparison: Comparison) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(a, b)| {
            compare_values(&a.scalar(), &b.scalar(), comparison, FloatIdentity::Sql).is_ok()
        })
}

pub(crate) struct ResultSignature {
    pub(crate) rows_out: usize,
    /// Every cell, floats by their canonical bits.
    pub(crate) checksum: u64,
    /// Every cell except the finite values of bounded columns, which `float_cells` holds.
    pub(crate) exact_checksum: u64,
    /// `None` when no column is bounded, or when the cells cannot be paired exactly.
    pub(crate) float_cells: Option<Vec<FloatCell>>,
    pub(crate) report_floats: bool,
}

impl ResultSignature {
    /// Exact agreement, except that bounded cells may differ within `comparison`.
    pub(crate) fn agrees(&self, other: &Self, comparison: Option<Comparison>) -> bool {
        self.rows_out == other.rows_out
            && self.exact_checksum == other.exact_checksum
            && match (comparison, &self.float_cells, &other.float_cells) {
                (Some(comparison), Some(a), Some(b)) => float_cells_agree(a, b, comparison),
                _ => self.checksum == other.checksum,
            }
    }
}

/// Exact agreement, except that the cells of a workload's bounded columns may differ within
/// its declared comparison.
pub(crate) fn reports_agree(
    base: &WorkloadResult,
    current: &WorkloadResult,
    comparison: Option<Comparison>,
) -> bool {
    base.rows_out == current.rows_out
        && base.exact_checksum == current.exact_checksum
        && match (comparison, &base.float_values, &current.float_values) {
            (Some(comparison), Some(a), Some(b)) => float_cells_agree(a, b, comparison),
            _ => base.checksum == current.checksum,
        }
}

#[derive(Default)]
struct EncodedResultRow {
    text: String,
    exact: Vec<u8>,
    floats: Vec<FloatCell>,
}

impl EncodedResultRow {
    /// Encodes one row. With `split`, the finite values of bounded columns move to `floats`
    /// and leave only a marker in `exact`.
    fn encode(&mut self, batch: &RowVector, row: usize, bounded: &[bool], split: bool) {
        self.exact.clear();
        self.floats.clear();
        for (column, values) in batch.columns.iter().enumerate() {
            let keep = split && bounded[column];
            match values.get_scalar(row) {
                ScalarValue::Float64(value) => {
                    let value = if value == 0.0 { 0.0 } else { value };
                    self.exact.push(1);
                    self.encode_float(FloatCell::Float64 { f64: value }, keep);
                }
                ScalarValue::Float32(value) => {
                    let value = if value == 0.0 { 0.0 } else { value };
                    self.exact.push(2);
                    self.encode_float(FloatCell::Float32 { f32: value }, keep);
                }
                ScalarValue::Null(_) => {
                    self.exact.push(3);
                }
                value => {
                    let exact = match &value {
                        ScalarValue::Variant(value) => value.as_bytes(),
                        ScalarValue::Binary(value) => value.as_slice(),
                        _ => {
                            self.text.clear();
                            write!(&mut self.text, "{value}").expect("write to String");
                            self.text.as_bytes()
                        }
                    };
                    self.exact.push(4);
                    self.exact
                        .extend_from_slice(&(exact.len() as u64).to_le_bytes());
                    self.exact.extend_from_slice(exact);
                }
            }
        }
    }

    /// Every NaN shares one marker and zeros arrive with a positive sign (SQL equality).
    fn encode_float(&mut self, cell: FloatCell, keep: bool) {
        let (nan, infinite, negative, bits) = match cell {
            FloatCell::Float64 { f64 } => (
                f64.is_nan(),
                f64.is_infinite(),
                f64.is_sign_negative(),
                f64.to_bits(),
            ),
            FloatCell::Float32 { f32 } => (
                f32.is_nan(),
                f32.is_infinite(),
                f32.is_sign_negative(),
                u64::from(f32.to_bits()),
            ),
        };
        if nan {
            self.exact.push(1);
        } else if infinite {
            self.exact.push(if negative { 2 } else { 3 });
        } else {
            self.exact.push(0);
            if keep {
                self.floats.push(cell);
            } else {
                self.exact.extend_from_slice(&bits.to_le_bytes());
            }
        }
    }

    fn hash_into(&self, hash: &mut Xxh3_64) {
        hash.update(&(self.exact.len() as u64).to_le_bytes());
        hash.update(&self.exact);
    }
}

fn hash_result_schema(schema: &Schema) -> Xxh3_64 {
    let mut checksum = Xxh3_64::new();
    for field in &schema.fields {
        let data_type = field.data_type.to_string();
        checksum.update(&(data_type.len() as u64).to_le_bytes());
        checksum.update(data_type.as_bytes());
    }
    checksum
}

struct OrderedResultSignature {
    rows_out: usize,
    bounded: Vec<bool>,
    bounded_columns: usize,
    full: Xxh3_64,
    split: Xxh3_64,
    float_cells: Option<Vec<FloatCell>>,
    scratch: EncodedResultRow,
}

impl OrderedResultSignature {
    fn new(schema: &Schema, bounded: &[bool]) -> Self {
        let hash = hash_result_schema(schema);
        let bounded_columns = bounded.iter().filter(|&&b| b).count();
        Self {
            rows_out: 0,
            bounded: bounded.to_vec(),
            bounded_columns,
            full: hash.clone(),
            split: hash,
            float_cells: (bounded_columns != 0).then(Vec::new),
            scratch: EncodedResultRow::default(),
        }
    }

    fn push(&mut self, batch: &RowVector) {
        self.rows_out += batch.active_rows();
        if self.rows_out.saturating_mul(self.bounded_columns) > MAX_RESULT_FLOATS {
            self.float_cells = None;
        }
        for row in 0..batch.num_rows {
            if batch
                .selection
                .as_ref()
                .is_some_and(|mask| !mask.is_selected(row))
            {
                continue;
            }
            self.scratch.encode(batch, row, &self.bounded, false);
            self.scratch.hash_into(&mut self.full);
            if let Some(cells) = &mut self.float_cells {
                self.scratch.encode(batch, row, &self.bounded, true);
                self.scratch.hash_into(&mut self.split);
                cells.extend_from_slice(&self.scratch.floats);
            }
        }
    }

    fn finish(self) -> ResultSignature {
        let checksum = self.full.digest();
        ResultSignature {
            rows_out: self.rows_out,
            checksum,
            exact_checksum: if self.float_cells.is_some() {
                self.split.digest()
            } else {
                checksum
            },
            report_floats: self.rows_out.saturating_mul(self.bounded_columns) <= MAX_REPORT_FLOATS,
            float_cells: self.float_cells,
        }
    }
}

pub(crate) fn consume_benchmark_result(
    mut stream: QueryStream,
    plan: &LogicalPlan,
    started: Instant,
    workload: &WorkloadDef<'_>,
    tolerance: Option<&FloatTolerance<'_>>,
) -> exn::Result<(ResultSignature, ExecutionProfile, f64), BenchError> {
    let schema = stream.schema().clone();
    let bounded = bounded_columns(workload.name, &schema, tolerance)?;
    if !workload.spill_workload || !plan_is_ordered(plan) {
        let (batches, profile) = stream
            .collect_with_profile()
            .map_err(BenchError::from_dataframe)?;
        let elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        return Ok((
            compute_result_signature(plan, &schema, &batches, &bounded),
            profile,
            elapsed_ms,
        ));
    }

    // The spill budget cannot retain all batches. Pause timing while signing each one.
    let mut elapsed = started.elapsed();
    let mut signature = OrderedResultSignature::new(&schema, &bounded);
    let mut resumed = Instant::now();
    for batch in stream.by_ref() {
        let batch = batch.map_err(BenchError::from_dataframe)?;
        elapsed += resumed.elapsed();
        signature.push(&batch);
        drop(batch);
        resumed = Instant::now();
    }
    let elapsed_ms = (elapsed + resumed.elapsed()).as_secs_f64() * 1000.0;
    let profile = stream.profile().cloned().ok_or_else(|| {
        BenchError::internal("Ordered result stream finished without an execution profile")
    })?;
    Ok((signature.finish(), profile, elapsed_ms))
}

/// Signs a result. Ordered results hash rows in order. Unordered results hash rows sorted by
/// their exact encoding, so the order is a total order over exact values. Bounded cells are
/// paired by the rows' remaining exact cells; when two rows differ only in bounded columns the
/// pairing would depend on an approximate order, so the signature keeps no cells and the
/// result must match exactly.
pub(crate) fn compute_result_signature(
    plan: &LogicalPlan,
    schema: &Schema,
    batches: &[RowVector],
    bounded: &[bool],
) -> ResultSignature {
    if plan_is_ordered(plan) {
        let mut signature = OrderedResultSignature::new(schema, bounded);
        for batch in batches {
            signature.push(batch);
        }
        return signature.finish();
    }
    let rows: Vec<(&RowVector, usize)> = batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows)
                .filter(move |&row| batch.selection.as_ref().is_none_or(|s| s.is_selected(row)))
                .map(move |row| (batch, row))
        })
        .collect();
    let rows_out = rows.len();
    let encode_sorted = |split: bool| {
        let mut encoded: Vec<EncodedResultRow> = rows
            .iter()
            .map(|&(batch, row)| {
                let mut result = EncodedResultRow::default();
                result.encode(batch, row, bounded, split);
                result
            })
            .collect();
        encoded.sort_unstable_by(|a, b| a.exact.cmp(&b.exact));
        encoded
    };
    let digest = |encoded: &[EncodedResultRow]| {
        let mut hash = hash_result_schema(schema);
        for row in encoded {
            row.hash_into(&mut hash);
        }
        hash.digest()
    };
    let checksum = digest(&encode_sorted(false));
    let float_count = rows_out.saturating_mul(bounded.iter().filter(|&&b| b).count());
    if float_count == 0 || float_count > MAX_RESULT_FLOATS {
        return ResultSignature {
            rows_out,
            checksum,
            exact_checksum: checksum,
            float_cells: None,
            report_floats: false,
        };
    }
    let split = encode_sorted(true);
    let paired = split.windows(2).all(|pair| pair[0].exact != pair[1].exact);
    ResultSignature {
        rows_out,
        checksum,
        exact_checksum: digest(&split),
        float_cells: paired.then(|| {
            split
                .iter()
                .flat_map(|row| row.floats.iter().copied())
                .collect()
        }),
        report_floats: paired && float_count <= MAX_REPORT_FLOATS,
    }
}
