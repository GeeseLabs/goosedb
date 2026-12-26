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

pub mod adaptive;
mod arg_extrema;
#[cfg(any(feature = "bench-internals", feature = "test-utils"))]
pub mod bench_support;
pub mod count_distinct;
pub mod exec;
pub mod extended;
pub mod filtered;
pub mod fused_decimal;
pub mod index_budget;
pub mod moments;
pub mod numeric;
pub mod ordered;
pub mod packed;
pub mod perfect;
pub mod probe;
pub mod rollup;
mod run_collapse;
pub mod shared;
pub mod slot;
pub mod spill;
pub mod table;

use std::sync::Arc;

pub use adaptive::DriverAggState;
pub(crate) use adaptive::run_partition_merge_tasks;
pub use exec::HashAggExec;
pub use exec::Ingest;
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
pub use numeric::WideDecimal;
pub use slot::AggSlot;
pub use slot::AggSpec;
pub use slot::ColumnarAccs;
pub use slot::DecimalAverage;
pub use slot::HashAggMode;
pub use slot::RollupPruneSpec;
use slot::TypedAccCol;
use slot::scalar_as_f64;
use slot::signed_sum_from_parts;
pub use table::GenericAggTable;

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
pub fn decode_dict_column(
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
