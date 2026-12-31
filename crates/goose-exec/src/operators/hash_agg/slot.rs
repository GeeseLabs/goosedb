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

//! Aggregate state for hash aggregation.
//!
//! - `spec` resolves an aggregate expression into an `AggSpec`; `partial_state` defines the
//!   partial-state columns it exchanges between phases.
//! - `scalar` holds row-at-a-time `AggSlot` state.
//! - `typed` stores one `TypedAccCol` per aggregate (including variable-width `ViewExtremaCol`).
//!   `update` folds input batches into it and `emit` produces its output columns.
//! - `columnar` groups the typed columns of one operator into `ColumnarAccs`.

pub mod columnar;
pub mod emit;
pub(crate) mod partial_state;
pub mod scalar;
pub mod spec;
pub mod typed;
pub mod update;

pub use columnar::ColumnarAccs;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
pub use scalar::AggSlot;
pub use scalar::DecimalAverage;
pub use spec::AggSpec;
pub use typed::TypedAccCol;

use crate::error::ExecError;
use crate::operators::ordering::sql_cmp_f64;

/// Per-shard rank-prefix pruning spec fused into a distributed prefix-partitioned
/// `CascadingRollup`. Levels `0..complete_levels` are co-located and complete on
/// each worker, so their rows can be streamed straight through `RankPrefix` (keeping
/// only the local top-K per partition in partial-state format) without materializing
/// `RollupOutput` or a `SharedCte`; upper levels `complete_levels..` cascade from the
/// prefix level and emit raw partial states directly to the downstream `HashAgg(Final)`.
#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct RollupPruneSpec {
    /// Finalized aggregate output schema (`[group_keys..., finalized_aggs...]`, with exact
    /// `ColumnId`s) so `window_exprs` can be evaluated against finalized complete-level rows.
    pub final_schema: goose_ir::Schema,
    /// Number of leading rollup levels (`0..complete_levels`) complete on each worker.
    #[rkyv(with = goose_ir::rkyv_ext::UsizeAsU64)]
    pub complete_levels: usize,
    /// Inclusive prefix ranking window expressions (`Rank`, `DenseRank`, or `RowNumber`).
    pub window_exprs: Vec<goose_ir::WindowExpr>,
    /// Non-zero per-partition rank bound (`rk <= partition_limit`).
    #[rkyv(with = goose_ir::rkyv_ext::UsizeAsU64)]
    pub partition_limit: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub enum HashAggMode {
    /// Partial-state output still needs the SQL result types to merge widened states.
    RollupPartial(Vec<DataType>),
    /// Prefix-partitioned partial rollup that streams complete lower levels through
    /// local rank-prefix pruning and emits tiny upper-level partial states directly.
    RollupPrunedPartial(Box<RollupPruneSpec>),
    Rollup,

    Single,
    Partial,
    Final,
}

#[inline]
fn scalar_as_i64(sv: &ScalarValue) -> Option<i64> {
    match sv {
        ScalarValue::Int64(x) => Some(*x),
        ScalarValue::Int32(x) => Some(*x as i64),
        ScalarValue::Int8(x) => Some(i64::from(*x)),
        ScalarValue::Int16(x) => Some(i64::from(*x)),
        ScalarValue::Float64(x) => Some(*x as i64),
        ScalarValue::Float32(x) => Some(*x as i64),
        _ => None,
    }
}

#[inline]
pub(crate) fn scalar_as_f64(sv: &ScalarValue) -> Option<f64> {
    match sv {
        ScalarValue::Decimal128(v, _, scale) => Some(*v as f64 / 10f64.powi((*scale).into())),
        ScalarValue::Float64(x) => Some(*x),
        ScalarValue::Float32(x) => Some(*x as f64),
        ScalarValue::Int64(x) => Some(*x as f64),
        ScalarValue::Int32(x) => Some(*x as f64),
        _ => sv.as_integer().map(|n| n as f64),
    }
}

#[inline]
fn f64_lt_sql(a: f64, b: f64) -> bool {
    sql_cmp_f64(a, b).is_lt()
}

#[inline]
fn f64_gt_sql(a: f64, b: f64) -> bool {
    sql_cmp_f64(a, b).is_gt()
}

#[inline]
pub(crate) fn signed_sum_from_parts(lo: i64, hi: i64) -> i128 {
    (i128::from(hi) << 64) | i128::from(lo as u64)
}

pub(crate) fn finish_unsigned_sum(sum: i128) -> Result<u64, ExecError> {
    u64::try_from(sum).map_err(|_| ExecError::overflow("Unsigned SUM overflow"))
}

pub(crate) fn finish_signed_sum(sum: i128) -> Result<i64, ExecError> {
    i64::try_from(sum).map_err(|_| ExecError::overflow("Integer SUM overflow"))
}

/// Signed SUM accumulates in `i128` and narrows to the declared result width.
fn signed_sum_scalar(sum: i128, output_type: &DataType) -> Result<ScalarValue, ExecError> {
    Ok(match output_type {
        DataType::Int32 => ScalarValue::Int32(
            i32::try_from(sum).map_err(|_| ExecError::overflow("Integer SUM overflow"))?,
        ),
        _ => ScalarValue::Int64(finish_signed_sum(sum)?),
    })
}

#[inline]
pub(crate) fn build_validity_from_flags(has_val: &[u8]) -> Option<Bitmap> {
    if has_val.iter().all(|&h| h != 0) {
        return None;
    }
    let mut bm = MutableBitmap::with_capacity(has_val.len());
    for &h in has_val {
        bm.push(h != 0);
    }
    Some(bm.freeze())
}

pub fn scalar_heap_bytes(sv: &ScalarValue) -> usize {
    match sv {
        ScalarValue::Utf8(s) => s.capacity(),
        ScalarValue::Binary(b) => b.capacity(),
        ScalarValue::Variant(value) => value.as_bytes().len(),
        _ => 0,
    }
}
