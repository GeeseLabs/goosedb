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

//! Comparison and boolean logical kernels backed by `goose-vector`'s fast paths.

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::error::FunctionError;
use crate::eval_binary as vec_eval_binary;
use crate::eval_unary_not as vec_eval_unary_not;

/// Evaluates comparison (`=`, `!=`, `<`, `<=`, `>`, `>=`) and logical (`AND`, `OR`) ops.
///
/// Comparisons and boolean logic are infallible across Goose's concrete types and preserve
/// `goose-vector`'s word-level/SIMD fast paths; when `active` is empty we short-circuit in O(1).
pub fn eval_cmp_or_logic(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if lhs.is_empty() || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Boolean, lhs.len()));
    }
    let mask = active.and_then(SelectivityVector::bitmap);
    if op.is_comparison() {
        return crate::kernels::eval_comparison_with_active(lhs, op, rhs, mask)
            .map_err(FunctionError::from_vector);
    }
    vec_eval_binary(lhs, op, rhs)
        .and_then(|v| v.with_active_rows(mask))
        .map_err(FunctionError::from_vector)
}

/// Evaluates unary boolean `NOT`.
pub fn eval_not(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if arg.is_empty() || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Boolean, arg.len()));
    }
    vec_eval_unary_not(arg)
        .and_then(|v| v.with_active_rows(active.and_then(SelectivityVector::bitmap)))
        .map_err(FunctionError::from_vector)
}

/// Evaluates a two-valued DISTINCT comparison, retaining only active rows in the result.
pub fn eval_distinct_selection(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, FunctionError> {
    use goose_vector::FlatVector;

    let len = lhs.len();
    if len != rhs.len() {
        exn::bail!(FunctionError::invalid_sql(
            "DISTINCT operand lengths differ"
        ));
    }
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(SelectivityVector::empty(len));
    }
    let negated = op == BinaryOp::IsDistinctFrom;
    if let (Vector::Constant(left), Vector::Constant(right)) = (lhs, rhs) {
        let equal = constant_not_distinct(left.value(), right.value())?;
        return Ok(if equal != negated {
            active
                .cloned()
                .unwrap_or_else(|| SelectivityVector::all(len))
        } else {
            SelectivityVector::empty(len)
        });
    }
    let null_constant = |v: &Vector| matches!(v, Vector::Constant(c) if c.value().is_null());
    let single_null = if null_constant(lhs) {
        Some(rhs)
    } else if null_constant(rhs) {
        Some(lhs)
    } else {
        None
    };
    if let Some(other) = single_null {
        let selection = match crate::eval_is_null(other, negated) {
            Vector::Constant(c) if matches!(c.value(), goose_ir::ScalarValue::Boolean(true)) => {
                SelectivityVector::all(len)
            }
            Vector::Constant(_) => SelectivityVector::empty(len),
            Vector::Flat(FlatVector::Boolean { values, .. }) => {
                SelectivityVector::from_bitmap(values)
            }
            _ => unreachable!("IS NULL is Boolean"),
        };
        return Ok(if let Some(act) = active {
            selection.intersect(act)
        } else {
            selection
        });
    }

    let equal = crate::eval_cmp_selection_with_active(lhs, BinaryOp::Eq, rhs, active)
        .map_err(FunctionError::from_vector)?;
    let both_nullable = lhs.may_have_nulls() && rhs.may_have_nulls();
    if !both_nullable && !negated {
        return Ok(equal);
    }
    let active_bm = active.and_then(SelectivityVector::bitmap);
    if !both_nullable && negated {
        if equal.is_all_selected() {
            return Ok(SelectivityVector::empty(len));
        }
        if equal.is_empty_selection() {
            return Ok(active
                .cloned()
                .unwrap_or_else(|| SelectivityVector::all(len)));
        }
    }
    let validity_word = |vec: &Vector, word_idx: usize| -> u64 {
        match vec {
            Vector::Flat(f) => f.nulls().map_or(u64::MAX, |bm| bm.get_word(word_idx)),
            Vector::Constant(c) => {
                if c.value().is_null() {
                    0
                } else {
                    u64::MAX
                }
            }
            Vector::Dictionary(_) => {
                let start = word_idx * 64;
                let end = (start + 64).min(len);
                let mut w = 0u64;
                for row in start..end {
                    if vec.decoded_row(row).is_some() {
                        w |= 1u64 << (row - start);
                    }
                }
                w
            }
        }
    };
    let eq_bm = equal.bitmap();
    let eq_all = equal.is_all_selected();
    let nw = len.div_ceil(64);
    let mut words = goose_vector::MutableBuffer::<u64>::with_capacity(nw);
    for w_idx in 0..nw {
        let mut mask = active_bm.map_or(u64::MAX, |bm| bm.get_word(w_idx));
        if w_idx + 1 == nw {
            let rem = len % 64;
            if rem != 0 {
                mask &= (1u64 << rem) - 1;
            }
        }
        if mask == 0 {
            words.push(0);
            continue;
        }
        let eq_word = match eq_bm {
            Some(bm) => bm.get_word(w_idx),
            None if eq_all => u64::MAX,
            None => 0,
        };
        let both_null = if both_nullable {
            !validity_word(lhs, w_idx) & !validity_word(rhs, w_idx)
        } else {
            0
        };
        let not_distinct = eq_word | both_null;
        let out_word = if negated { !not_distinct } else { not_distinct };
        words.push(out_word & mask);
    }
    drop(equal);
    Ok(SelectivityVector::from_bitmap(
        goose_vector::Bitmap::from_raw_words(words.freeze(), len),
    ))
}

fn constant_not_distinct(
    left: &goose_ir::ScalarValue,
    right: &goose_ir::ScalarValue,
) -> exn::Result<bool, FunctionError> {
    if left.is_null() || right.is_null() {
        return Ok(left.is_null() && right.is_null());
    }
    Ok(left
        .sql_partial_cmp(right)
        .ok_or_else(|| FunctionError::type_mismatch("Incomparable DISTINCT operands"))?
        .is_eq())
}

pub fn eval_distinct(
    op: BinaryOp,
    lhs: &Vector,
    rhs: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if let (Vector::Constant(left), Vector::Constant(right)) = (lhs, rhs)
        && lhs.len() == rhs.len()
        && active.is_none_or(SelectivityVector::is_all_selected)
    {
        let equal = constant_not_distinct(left.value(), right.value())?;
        return Ok(Vector::new_constant(
            goose_ir::ScalarValue::Boolean(equal == (op == BinaryOp::IsNotDistinctFrom)),
            lhs.len(),
        ));
    }
    let selected = eval_distinct_selection(op, lhs, rhs, active)?;
    let len = selected.len();
    let active = active.and_then(SelectivityVector::bitmap);
    if selected.is_all_selected() || selected.is_empty_selection() {
        let uniform = selected.is_all_selected();
        if let Some(mask) = active {
            return Ok(Vector::Flat(goose_vector::FlatVector::Boolean {
                values: if uniform {
                    goose_vector::Bitmap::new_all_set(len)
                } else {
                    goose_vector::Bitmap::new_all_unset(len)
                },
                nulls: Some(mask.clone()),
            }));
        }
        return Ok(Vector::new_constant(
            goose_ir::ScalarValue::Boolean(uniform),
            len,
        ));
    }
    Ok(Vector::Flat(goose_vector::FlatVector::Boolean {
        values: selected.into_bitmap(),
        nulls: active.cloned(),
    }))
}
