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

//! Active-lane-aware binary arithmetic dispatch and sparse `<= 25%` active-lane evaluation.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::SelectivityVector;
use goose_vector::bitmap::combine_nulls;
use goose_vector::buffer::MutableBuffer;
use goose_vector::error::VectorError;
use goose_vector::vector::FlatVector;
use goose_vector::vector::Vector;

use crate::error::FunctionError;
use crate::kernels::arith::FloatCanonical;
use crate::kernels::arith::checked_integer_op;
use crate::kernels::arith::eval_binary;
use crate::kernels::arith::eval_dictionary_broadcast;
use crate::kernels::cast::eval_cast;
use crate::kernels::decimal_arith::eval_fixed_decimal;

/// Evaluates binary arithmetic (`+`, `-`, `*`, `/`, `%`) respecting `active` lanes.
///
/// When `active` is `None` (all lanes active) and both operands already match `out_type` for
/// non-decimal primitives, delegates directly to contiguous slice fast paths.
/// When `active` is `Some(sel)`, unselected lanes NEVER execute division/modulo/decimal overflow
/// checks.
pub(crate) fn eval_binary_arith(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
    out_type: &DataType,
) -> exn::Result<Vector, FunctionError> {
    let len = lhs.len();
    let selected = active.map_or(len, SelectivityVector::active_count);
    if selected == 0 {
        let dt = if *out_type != DataType::Null {
            out_type.clone()
        } else {
            goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type())
                .unwrap_or(DataType::Null)
        };
        return Ok(Vector::new_null(dt, len));
    }

    let target_dt = if *out_type != DataType::Null {
        out_type.clone()
    } else {
        goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type()).ok_or_else(
            || {
                FunctionError::type_mismatch(format!(
                    "Cannot apply {op} to {:?} and {:?}",
                    lhs.data_type(),
                    rhs.data_type()
                ))
            },
        )?
    };

    if lhs.data_type() == DataType::Null || rhs.data_type() == DataType::Null {
        return Ok(Vector::new_null(target_dt, len));
    }

    // The dense kernels derive their output type from the operands. Preserve a
    // caller's explicit decimal scale, a wider numeric output, and the masked
    // evaluator's coercions.
    let native = goose_ir::decimal::arithmetic_type(&lhs.data_type(), op, &rhs.data_type());
    let native_type = || native.as_ref() == Some(&target_dt);
    let widened = native
        .as_ref()
        .is_some_and(|n| *n != target_dt && n.is_numeric() && target_dt.is_numeric());
    if selected == len
        && (active.is_none() && !widened && !matches!(target_dt, DataType::Decimal(..))
            || native_type())
    {
        return eval_binary(lhs, op, rhs).map_err(FunctionError::from_vector);
    }
    if matches!(lhs, Vector::Constant(_)) && matches!(rhs, Vector::Constant(_)) && native_type() {
        let scalar = eval_binary(lhs, op, rhs).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }

    // Preserve dictionary encoding on masked `Dict op Const`, `Const op Dict`, and
    // same-codes `Dict op Dict` when native types match: evaluate once on the smaller
    // dictionary entries and apply `active` only to the outer validity bitmap.
    if native_type()
        && let Some(dict_out) = eval_dictionary_broadcast(lhs, op, rhs)
    {
        return mask_vector(&dict_out, active);
    }

    if matches!(op, BinaryOp::Div | BinaryOp::IntDiv)
        && goose_ir::decimal::parts(&lhs.data_type()).is_some()
        && goose_ir::decimal::parts(&rhs.data_type()).is_some()
    {
        let masked = if matches!(lhs, Vector::Constant(_)) && !matches!(rhs, Vector::Constant(_)) {
            eval_binary(lhs, op, &mask_vector(rhs, active)?)
        } else {
            eval_binary(&mask_vector(lhs, active)?, op, rhs)
        };
        return masked.map_err(FunctionError::from_vector);
    }
    if let DataType::Decimal(p, s) = target_dt {
        // In a mostly selected batch the contiguous coefficient loop is cheaper
        // than a scalar builder. Mark inactive rows NULL on one operand so the
        // binary kernel skips their arithmetic, including any overflow checks.
        if selected >= len.div_ceil(2) && native_type() {
            let masked = match (lhs, rhs) {
                (Vector::Flat(_), Vector::Flat(_) | Vector::Constant(_)) => {
                    eval_binary(&mask_vector(lhs, active)?, op, rhs)
                }
                (Vector::Constant(_), Vector::Flat(_)) => {
                    eval_binary(lhs, op, &mask_vector(rhs, active)?)
                }
                _ => return eval_fixed_decimal(lhs, op, rhs, active, p, s),
            };
            return masked.map_err(FunctionError::from_vector);
        }
        return eval_fixed_decimal(lhs, op, rhs, active, p, s);
    }
    // Cast operands lazily on active lanes only if types differ.
    let l_ref = if lhs.data_type() == target_dt {
        lhs
    } else {
        &eval_cast(lhs, active, &target_dt)?
    };
    let r_ref = if rhs.data_type() == target_dt {
        rhs
    } else {
        &eval_cast(rhs, active, &target_dt)?
    };

    // Evaluate constant-pair arithmetic once as a scalar and mask only the result.
    if matches!(l_ref, Vector::Constant(_)) && matches!(r_ref, Vector::Constant(_)) {
        let scalar = eval_binary(l_ref, op, r_ref).map_err(FunctionError::from_vector)?;
        return mask_vector(&scalar, active);
    }
    // Dictionary fast path after type coercion (e.g. `Dict(Int32) + Int64` -> `Dict(Int64) +
    // Int64`).
    if let Some(dict_out) = eval_dictionary_broadcast(l_ref, op, r_ref) {
        return mask_vector(&dict_out, active);
    }
    // Sparse active-lane fast path: when <= 25% of rows are active, evaluate ONLY
    // selected non-null rows instead of scanning the full `0..len` physical batch.
    if let Some(sel) = active
        && selected.saturating_mul(4) <= len
        && let Some(sparse_out) = eval_sparse_primitive_arith(op, l_ref, r_ref, sel, &target_dt)
    {
        return sparse_out.map_err(FunctionError::from_vector);
    }
    // One masked operand supplies the result validity for all primitive operations.
    // Preserve a constant right operand for the scalar-broadcast kernels.
    let masked = if matches!(l_ref, Vector::Constant(_)) && !matches!(r_ref, Vector::Constant(_)) {
        eval_binary(l_ref, op, &mask_vector(r_ref, active)?)
    } else {
        eval_binary(&mask_vector(l_ref, active)?, op, r_ref)
    };
    masked.map_err(FunctionError::from_vector)
}

enum SparseSrc<'a, T: Copy> {
    Flat(&'a [T]),
    Const(T),
    Dict(&'a [u32], &'a [T]),
}

impl<T: Copy> SparseSrc<'_, T> {
    #[inline(always)]
    fn get(&self, i: usize) -> T {
        match self {
            Self::Flat(sl) => sl[i],
            Self::Const(c) => *c,
            Self::Dict(idx, vals) => vals[idx[i] as usize],
        }
    }
}

/// Evaluates primitive binary arithmetic/bitwise operations strictly on active non-null
/// indices when `active` is sparse (`<= 25%` of `len`), avoiding full-batch scans and
/// unnecessary dictionary flattening.
fn eval_sparse_primitive_arith(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: &SelectivityVector,
    target_dt: &DataType,
) -> Option<exn::Result<Vector, VectorError>> {
    let supported = match target_dt {
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => matches!(
            op,
            BinaryOp::Add
                | BinaryOp::Sub
                | BinaryOp::Mul
                | BinaryOp::IntDiv
                | BinaryOp::Mod
                | BinaryOp::BitAnd
                | BinaryOp::BitOr
                | BinaryOp::BitXor
                | BinaryOp::ShiftLeft
                | BinaryOp::ShiftRight
        ),
        DataType::Float32 | DataType::Float64 => matches!(
            op,
            BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod
        ),
        _ => false,
    };
    if !supported {
        return None;
    }
    let len = lhs.len();
    let act_bm = active.bitmap()?;
    let l_nulls = lhs.null_bitmap();
    let r_nulls = rhs.null_bitmap();
    let op_nulls = combine_nulls(l_nulls.as_ref(), r_nulls.as_ref());
    let valid = combine_nulls(Some(act_bm), op_nulls.as_ref())?;
    if !valid.any_set() {
        return Some(Ok(Vector::new_null(target_dt.clone(), len)));
    }

    macro_rules! sparse_src {
        ($kind:ident, $vec:expr) => {
            match $vec {
                Vector::Flat(FlatVector::$kind { values, .. }) => {
                    Some(SparseSrc::Flat(values.as_slice()))
                }
                Vector::Constant(c) => match *c.value() {
                    ScalarValue::$kind(x) => Some(SparseSrc::Const(x)),
                    _ => None,
                },
                Vector::Dictionary(d) => match d.values.as_ref() {
                    FlatVector::$kind { values, .. } => {
                        Some(SparseSrc::Dict(d.indices.as_slice(), values.as_slice()))
                    }
                    _ => None,
                },
                _ => None,
            }
        };
    }

    macro_rules! sparse_int_kind {
        ($kind:ident, $ty:ty) => {{
            let ls = sparse_src!($kind, lhs)?;
            let rs = sparse_src!($kind, rhs)?;
            if !matches!(
                op,
                BinaryOp::Add
                    | BinaryOp::Sub
                    | BinaryOp::Mul
                    | BinaryOp::IntDiv
                    | BinaryOp::Mod
                    | BinaryOp::BitAnd
                    | BinaryOp::BitOr
                    | BinaryOp::BitXor
                    | BinaryOp::ShiftLeft
                    | BinaryOp::ShiftRight
            ) {
                return None;
            }
            let eval = || -> exn::Result<Vector, VectorError> {
                let mut out = MutableBuffer::<$ty>::zeroed(len);
                let dst = out.as_mut_slice();
                for i in valid.iter_set_bits() {
                    dst[i] = checked_integer_op!(op, ls.get(i), rs.get(i));
                }
                Ok(Vector::Flat(FlatVector::$kind {
                    values: out.freeze(),
                    nulls: Some(valid),
                }))
            };
            Some(eval())
        }};
    }

    macro_rules! sparse_float_kind {
        ($kind:ident, $ty:ty) => {{
            let ls = sparse_src!($kind, lhs)?;
            let rs = sparse_src!($kind, rhs)?;
            let mut out = MutableBuffer::<$ty>::zeroed(len);
            let dst = out.as_mut_slice();
            for i in valid.iter_set_bits() {
                let a = ls.get(i);
                let b = rs.get(i);
                dst[i] = match op {
                    BinaryOp::Add => (a + b).canonicalize_nan(),
                    BinaryOp::Sub => (a - b).canonicalize_nan(),
                    BinaryOp::Mul => (a * b).canonicalize_nan(),
                    BinaryOp::Div => (a / b).canonicalize_nan(),
                    BinaryOp::Mod => (a % b).canonicalize_nan(),
                    _ => return None,
                };
            }
            Some(Ok(Vector::Flat(FlatVector::$kind {
                values: out.freeze(),
                nulls: Some(valid),
            })))
        }};
    }

    match target_dt {
        DataType::Int8 => sparse_int_kind!(Int8, i8),
        DataType::Int16 => sparse_int_kind!(Int16, i16),
        DataType::Int32 => sparse_int_kind!(Int32, i32),
        DataType::Int64 => sparse_int_kind!(Int64, i64),
        DataType::UInt8 => sparse_int_kind!(UInt8, u8),
        DataType::UInt16 => sparse_int_kind!(UInt16, u16),
        DataType::UInt32 => sparse_int_kind!(UInt32, u32),
        DataType::UInt64 => sparse_int_kind!(UInt64, u64),
        DataType::Float32 => sparse_float_kind!(Float32, f32),
        DataType::Float64 => sparse_float_kind!(Float64, f64),
        _ => None,
    }
}

pub(crate) fn mask_vector(
    vector: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    vector
        .clone()
        .with_active_rows(active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}
