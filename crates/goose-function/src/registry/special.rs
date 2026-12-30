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

//! Special polymorphic scalar evaluators (`COALESCE`, `NULLIF`).

use std::borrow::Cow;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::error::FunctionError;
use crate::kernels::cast_vector_with_active;
use crate::kernels::eval_cmp_selection_with_active;

pub(crate) fn eval_coalesce(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    let mut target_dt = out_type.clone();
    if target_dt == DataType::Null {
        for a in args {
            let t = a.data_type();
            if t != DataType::Null {
                target_dt = if target_dt == DataType::Null {
                    t
                } else {
                    DataType::super_type(&target_dt, &t).unwrap_or(target_dt)
                };
            }
        }
    }
    if len == 0 || target_dt == DataType::Null || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(target_dt, len));
    }
    let mask = active.and_then(SelectivityVector::bitmap);
    if mask.is_none()
        && let Some(first) = args.first().filter(|first| !first.may_have_nulls())
    {
        return cast_vector_with_active(first, None, &target_dt, false)
            .map_err(FunctionError::from_vector);
    }
    if let Some(first) = args
        .iter()
        .find(|v| !matches!(v, Vector::Constant(c) if c.value().is_null()))
        && matches!(first, Vector::Constant(_))
    {
        return cast_vector_with_active(first, mask, &target_dt, false)
            .map_err(FunctionError::from_vector);
    }

    // Two inputs with the same numeric type need neither casts nor a gather
    // permutation. Mixed types still cast only rows that need the next value.
    if let [left, right] = args
        && left.data_type() == target_dt
        && right.data_type() == target_dt
    {
        goose_vector::with_number_types!(|T| {
            if target_dt == <T as goose_vector::ConcreteType>::default_data_type() {
                return Ok(crate::vectorize::vectorize_2_nullable::<T, T, T, _>(
                    left.view::<T>().expect("common numeric type"),
                    right.view::<T>().expect("common numeric type"),
                    active,
                    (),
                    Option::or,
                ));
            }
        });
    }

    let mut remaining = mask.cloned().unwrap_or_else(|| Bitmap::new_all_set(len));
    let mut order = vec![u32::MAX; len];
    let mut parts = Vec::new();
    let mut written = 0u32;
    for &arg in args {
        if matches!(arg, Vector::Constant(c) if c.value().is_null()) {
            continue;
        }
        let valid = arg.null_bitmap();
        let chosen = valid
            .as_ref()
            .map_or_else(|| remaining.clone(), |valid| remaining.bitwise_and(valid));
        if !chosen.any_set() {
            continue;
        }
        let input = if arg.data_type() == target_dt {
            Cow::Borrowed(arg)
        } else {
            Cow::Owned(
                cast_vector_with_active(arg, Some(&chosen), &target_dt, false)
                    .map_err(FunctionError::from_vector)?,
            )
        };
        let mut rows = Vec::with_capacity(chosen.count_ones());
        for row in chosen.iter_set_bits() {
            rows.push(row as u32);
            order[row] = written;
            written += 1;
        }
        parts.push(input.take_shared(&rows));
        let Some(valid) = valid else { break };
        remaining = remaining.bitwise_and(&valid.bitwise_not());
        if !remaining.any_set() {
            break;
        }
    }
    if parts.is_empty() {
        return Ok(Vector::new_null(target_dt, len));
    }
    if parts.len() == 1 && written as usize == len {
        return Ok(parts.pop().unwrap());
    }
    if written as usize != len {
        parts.push(Vector::new_null(target_dt.clone(), 1));
        for row in &mut order {
            if *row == u32::MAX {
                *row = written;
            }
        }
    }
    let parts: Vec<_> = parts.iter().collect();
    let result = Vector::concat(&target_dt, &parts).map_err(FunctionError::from_vector)?;
    Ok(result.take_shared(&order))
}

fn nullif_pair(
    a: &ScalarValue,
    b: &ScalarValue,
    target_dt: &DataType,
) -> exn::Result<ScalarValue, FunctionError> {
    if a.is_null() {
        return Ok(ScalarValue::Null(target_dt.clone()));
    }
    if b.is_null() {
        return if a.data_type() == *target_dt || *target_dt == DataType::Null {
            Ok(a.clone())
        } else {
            Ok(a.cast_to(target_dt).map_err(FunctionError::from_ir)?)
        };
    }
    let ta = a.data_type();
    let tb = b.data_type();
    let equal = if ta == tb || (ta.is_numeric() && tb.is_numeric()) {
        a.sql_partial_cmp(b).is_some_and(|o| o.is_eq())
    } else {
        let common = DataType::super_type(&ta, &tb).ok_or_else(|| {
            FunctionError::type_mismatch(format!("Incompatible types in NULLIF: {ta} and {tb}"))
        })?;
        let ac = a.cast_to(&common).map_err(FunctionError::from_ir)?;
        let bc = b.cast_to(&common).map_err(FunctionError::from_ir)?;
        ac.sql_partial_cmp(&bc).is_some_and(|o| o.is_eq())
    };
    if equal {
        Ok(ScalarValue::Null(target_dt.clone()))
    } else if a.data_type() == *target_dt || *target_dt == DataType::Null {
        Ok(a.clone())
    } else {
        Ok(a.cast_to(target_dt).map_err(FunctionError::from_ir)?)
    }
}

/// Active rows on which NULLIF preserves the left operand,
/// including its existing validity. A NULL right operand never matches.
pub fn nullif_keep(
    left: &Vector,
    right: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, FunctionError> {
    let mut scratch = goose_vector::eval_memory::EvalScratchGuard::default();
    if goose_vector::eval_memory::is_active() {
        let lt = left.data_type();
        let rt = right.data_type();
        let narrow_rhs_const = lt == DataType::Int32
            && matches!(
                right,
                Vector::Constant(c) if matches!(c.value(), ScalarValue::Int64(x) if i32::try_from(*x).is_ok())
            );
        if lt != rt
            && !narrow_rhs_const
            && !lt.is_decimal_float_pair(&rt)
            && !lt.is_wide_integer_float_pair(&rt)
            && let Some(common) = DataType::super_type(&lt, &rt)
            && !matches!(common, DataType::Decimal(..) | DataType::Null)
        {
            let masked = active.is_some_and(|s| !s.is_all_selected());
            let mut bytes = 0usize;
            if lt != common {
                bytes = bytes.saturating_add(left.cast_workspace(&common, masked));
            }
            if rt != common {
                bytes = bytes.saturating_add(right.cast_workspace(&common, masked));
            }
            scratch
                .try_reserve_total(bytes)
                .map_err(FunctionError::from_vector)?;
        }
    }
    let equal = eval_cmp_selection_with_active(left, BinaryOp::Eq, right, active)
        .map_err(FunctionError::from_vector)?;
    drop(scratch);
    Ok(active
        .cloned()
        .unwrap_or_else(|| SelectivityVector::all(left.len()))
        .difference(&equal))
}

pub(crate) fn eval_nullif(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if args.len() != 2 {
        exn::bail!(FunctionError::invalid_sql(format!(
            "NULLIF expects 2 arguments, got {}",
            args.len()
        )));
    }
    let target_dt = if *out_type != DataType::Null {
        out_type.clone()
    } else {
        args[0].data_type()
    };
    if matches!(args[0], Vector::Constant(c) if c.value().is_null()) {
        return Ok(Vector::new_null(target_dt, len));
    }
    // Reuse the left payload and clear exactly the rows where equality is true.
    // A NULL right operand must leave the left value intact.
    let left_dt = args[0].data_type();
    let right_dt = args[1].data_type();
    let null_right = matches!(args[1], Vector::Constant(c) if c.value().is_null());
    let fast_cmp =
        null_right || left_dt == right_dt || (left_dt.is_numeric() && right_dt.is_numeric());
    if left_dt == target_dt
        && target_dt != DataType::Null
        && fast_cmp
        && args.iter().any(|v| !matches!(v, Vector::Constant(_)))
    {
        let keep = if null_right {
            active
                .cloned()
                .unwrap_or_else(|| SelectivityVector::all(len))
        } else {
            nullif_keep(args[0], args[1], active)?
        };
        if keep.is_empty_selection() {
            return Ok(Vector::new_null(target_dt, len));
        }
        if let Vector::Constant(c) = args[0] {
            // A masked Boolean owns a values bitmap and borrows the keep mask.
            // Other non-null broadcasts store one copy and a code per row.
            let payload = match c.value() {
                ScalarValue::Utf8(s) => s.len(),
                ScalarValue::Binary(b) => b.len(),
                ScalarValue::Variant(v) => v.as_bytes().len(),
                _ => 0,
            };
            let broadcast = args[0].cast_workspace(&target_dt, !keep.is_all_selected());
            goose_vector::eval_memory::try_reserve_eval_bytes(payload.saturating_add(broadcast))
                .map_err(FunctionError::from_vector)?;
        }
        return args[0]
            .clone()
            .with_active_rows(keep.bitmap())
            .map_err(FunctionError::from_vector);
    }
    crate::vectorize::eval_masked_scalar(args, active, &target_dt, len, |row| {
        nullif_pair(&row[0], &row[1], &target_dt)
    })
}
