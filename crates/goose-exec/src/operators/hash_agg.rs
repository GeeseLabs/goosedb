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

pub(crate) mod adaptive;
mod arg_extrema;
#[cfg(any(feature = "bench-internals", feature = "test-utils"))]
pub mod bench_support;
pub(crate) mod count_distinct;
pub(crate) mod exec;
pub(crate) mod extended;
pub(crate) mod filtered;
pub(crate) mod index_budget;
pub(crate) mod moments;
pub(crate) mod numeric;
pub(crate) mod ordered;
pub(crate) mod packed;
pub(crate) mod perfect;
pub(crate) mod probe;
pub mod rollup;
mod run_collapse;
pub(crate) mod shared;
pub mod slot;
pub(crate) mod spill;
pub(crate) mod table;

use std::sync::Arc;

pub(crate) use adaptive::DriverAggState;
pub(crate) use adaptive::run_partition_merge_tasks;
pub(crate) use exec::HashAggExec;
pub(crate) use exec::Ingest;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;
pub(crate) use numeric::WideDecimal;
pub(crate) use slot::AggSlot;
pub(crate) use slot::AggSpec;
pub(crate) use slot::ColumnarAccs;
pub(crate) use slot::DecimalAverage;
pub use slot::HashAggMode;
pub(crate) use slot::RollupPruneSpec;
use slot::scalar_as_f64;
use slot::signed_sum_from_parts;
pub(crate) use table::GenericAggTable;

use crate::expr_eval::eval_expr;

/// Processes a fully merged batch on its partition's finalization thread. Returning
/// a batch retains it in partition order; returning None consumes it completely.
pub(crate) type FinalGroupSink<'a> = &'a (
        dyn Fn(
    goose_vector::RowVector,
) -> exn::Result<Option<goose_vector::RowVector>, crate::ExecError>
            + Sync
    );

/// Decodes a dictionary-encoded group key column (`UInt8`/`UInt16`/`UInt32` codes or NULL
/// constant) back into a `Vector::Dictionary` backed by `labels`.
pub(crate) fn decode_dict_column(
    column: &Vector,
    labels: &Vector,
) -> exn::Result<Vector, crate::ExecError> {
    if matches!(column, Vector::Constant(c) if c.value().is_null()) {
        return Ok(Vector::new_constant(
            ScalarValue::Null(DataType::Utf8),
            column.len(),
        ));
    }
    let (values, nulls) = widen_dict_indices(column)?;
    let out = Vector::from_dictionary(values, labels.clone(), nulls)
        .map_err(crate::ExecError::from_vector)?;
    Ok(out)
}

fn widen_dict_indices(
    column: &Vector,
) -> exn::Result<(goose_vector::AlignedBuffer<u32>, Option<Bitmap>), crate::ExecError> {
    match column.to_flat() {
        FlatVector::UInt8 { values, nulls } => {
            let mut out = MutableBuffer::<u32>::with_capacity(values.len());
            for &v in values.as_slice() {
                out.push(u32::from(v));
            }
            Ok((out.freeze(), nulls))
        }
        FlatVector::UInt16 { values, nulls } => {
            let mut out = MutableBuffer::<u32>::with_capacity(values.len());
            for &v in values.as_slice() {
                out.push(u32::from(v));
            }
            Ok((out.freeze(), nulls))
        }
        FlatVector::UInt32 { values, nulls } => Ok((values, nulls)),
        _ => Err(exn::Exn::new(crate::ExecError::internal(
            "invalid dictionary group ID type",
        ))),
    }
}
