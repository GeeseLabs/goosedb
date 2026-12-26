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

use std::ops::Deref;
use std::path::Path;
use std::sync::Arc;

use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::runtime::SplitMix64;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use goose_vector::VectorError;

use crate::comparison::canonical_text;

/// Uniquely named directory under the system temporary directory. Dropping it removes the
/// directory and its contents, including when a test panics.
pub struct TestDir(tempfile::TempDir);

impl TestDir {
    /// Creates `goose-{label}-XXXXXX`; the random suffix keeps concurrent tests apart.
    pub fn new(label: &str) -> Self {
        Self(
            tempfile::Builder::new()
                .prefix(&format!("goose-{label}-"))
                .tempdir()
                .unwrap(),
        )
    }

    pub fn path(&self) -> &Path {
        self.0.path()
    }
}

impl AsRef<Path> for TestDir {
    fn as_ref(&self) -> &Path {
        self.path()
    }
}

impl Deref for TestDir {
    type Target = Path;
    fn deref(&self) -> &Path {
        self.path()
    }
}

/// Deterministic SplitMix64 PRNG shared across test generators and benchmark drivers.
pub struct SplitMixRng(SplitMix64);

impl SplitMixRng {
    pub fn new(seed: u64) -> Self {
        let mut rng = SplitMix64::new(seed);
        let _ = rng.next_u64();
        Self(rng)
    }

    pub fn from_raw_seed(seed: u64) -> Self {
        Self(SplitMix64::new(seed))
    }

    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        self.0.next_u64()
    }

    #[inline]
    pub fn gen_range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + (self.next_u64() % (hi - lo))
    }
}

pub fn i32_col(buf: MutableBuffer<i32>) -> Vector {
    Vector::Flat(FlatVector::Int32 {
        values: buf.freeze(),
        nulls: None,
    })
}

pub fn i64_col(buf: MutableBuffer<i64>) -> Vector {
    Vector::Flat(FlatVector::Int64 {
        values: buf.freeze(),
        nulls: None,
    })
}

pub fn f64_col(buf: MutableBuffer<f64>) -> Vector {
    Vector::Flat(FlatVector::Float64 {
        values: buf.freeze(),
        nulls: None,
    })
}

pub fn date32_col(buf: MutableBuffer<i32>) -> Vector {
    Vector::Flat(FlatVector::Date32 {
        values: buf.freeze(),
        nulls: None,
    })
}

pub fn str_col(builder: StringViewBuilder) -> Vector {
    Vector::Flat(builder.finish())
}

pub fn row_batch(schema: &Schema, cols: &[Vec<ScalarValue>]) -> RowVector {
    assert_eq!(schema.fields.len(), cols.len());
    let vectors = schema
        .fields
        .iter()
        .zip(cols)
        .map(|(f, vals)| Vector::from_scalars(&f.data_type, vals).unwrap())
        .collect();
    RowVector::new(Arc::new(schema.clone()), vectors).unwrap()
}

/// Extracts active rows from `batches` without concatenating or repacking columns.
pub fn batches_to_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let total: usize = batches.iter().map(RowVector::active_rows).sum();
    let mut rows = Vec::with_capacity(total);
    for batch in batches {
        rows.extend(batch.active_indices().map(|row| batch.get_row(row)));
    }
    rows
}

pub fn concat_batches_to_rows(
    schema: Arc<Schema>,
    batches: &[RowVector],
) -> exn::Result<Vec<Vec<ScalarValue>>, VectorError> {
    for batch in batches {
        if batch.active_rows() == 0 {
            continue;
        }
        if batch.columns.len() != schema.len() {
            exn::bail!(VectorError::type_mismatch(format!(
                "Cannot extract rows from a batch with {} columns into a schema with {} columns",
                batch.columns.len(),
                schema.len(),
            )));
        }
    }
    Ok(batches_to_rows(batches))
}

/// Lossless canonical text of each value (see [`canonical_text`]). Equal text means equal
/// SQL values of the same column, so callers may compare it exactly; it is never rounded.
pub fn format_rows(rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<String>> {
    rows.iter()
        .map(|r| r.iter().map(canonical_text).collect())
        .collect()
}

pub fn plan_is_ordered(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort { .. } => true,
        LogicalPlan::WithCtes { body, .. } => plan_is_ordered(body),
        LogicalPlan::Limit { input, .. } | LogicalPlan::Project { input, .. } => {
            plan_is_ordered(input)
        }
        _ => false,
    }
}

pub fn normalize_rows(rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<String>> {
    let mut formatted = format_rows(rows);
    formatted.sort();
    formatted
}

pub fn normalize_for_plan(plan: &LogicalPlan, rows: Vec<Vec<ScalarValue>>) -> Vec<Vec<String>> {
    if plan_is_ordered(plan) {
        format_rows(rows)
    } else {
        normalize_rows(rows)
    }
}
