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

use goose_ir::BinaryOp;
use goose_ir::ScalarValue;
use goose_ir::hash::TableSet;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;

/// A filter that can run on a decoded column before reading projected columns.
#[derive(Clone, Debug)]
pub enum EarlyPredicate {
    IsNull,
    IsNotNull,
    Runtime(RuntimeFilter),
    Cmp { op: BinaryOp, lit: ScalarValue },
    Between { low: ScalarValue, high: ScalarValue },
    InSet(Vec<ScalarValue>),
    Like(String),
    NotLike(String),
}

fn from_function_error(error: exn::Exn<goose_function::FunctionError>) -> exn::Exn<IoError> {
    let cause = IoError::new(error.code, error.message.clone());
    error.raise(cause)
}

pub fn eval_early_predicates(
    preds: &[EarlyPredicate],
    vec: &Vector,
    initial_active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, IoError> {
    let len = vec.len();
    if len == 0 {
        return Ok(SelectivityVector::all(0));
    }
    let mut sel: Option<SelectivityVector> = initial_active.cloned();
    if let Some(s) = &sel
        && s.active_count() == 0
    {
        return Ok(SelectivityVector::empty(len));
    }

    for pred in preds {
        let next = match pred {
            EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => {
                let want_null = matches!(pred, EarlyPredicate::IsNull);
                let mut bits = MutableBitmap::new();
                for i in 0..len {
                    bits.push(
                        sel.as_ref().is_none_or(|s| s.is_selected(i))
                            && vec.is_null(i) == want_null,
                    );
                }
                SelectivityVector::from_bitmap(bits.freeze())
            }
            EarlyPredicate::Runtime(rf) => rf.eval_on_vector(vec, sel.as_ref()),
            EarlyPredicate::Like(pattern) | EarlyPredicate::NotLike(pattern) => {
                let input = vec
                    .view::<goose_vector::Utf8Type>()
                    .ok_or_else(|| IoError::type_mismatch("LIKE requires a UTF8 column"))?;
                let result =
                    goose_function::string::match_literal_like(input, pattern, false, sel.as_ref())
                        .map_err(from_function_error)?;
                let Vector::Flat(FlatVector::Boolean { values, nulls, .. }) = result else {
                    return Err(exn::Exn::new(IoError::internal(
                        "LIKE kernel returned a non-boolean mask",
                    )));
                };
                let hits = SelectivityVector::from_bitmap(values);
                if matches!(pred, EarlyPredicate::NotLike(_)) {
                    // The kernel marks NULL and inactive positions invalid.
                    let valid = nulls.map_or_else(
                        || SelectivityVector::all(len),
                        SelectivityVector::from_bitmap,
                    );
                    valid.difference(&hits)
                } else {
                    hits
                }
            }
            EarlyPredicate::Cmp { op, lit } => {
                let rhs = Vector::new_constant(lit.clone(), len);
                goose_function::eval_cmp_selection_with_active(vec, *op, &rhs, sel.as_ref())
                    .map_err(IoError::from_vector)?
            }
            EarlyPredicate::Between { low, high } => {
                goose_function::eval_between_selection(vec, low, high, sel.as_ref())
                    .map_err(IoError::from_vector)?
            }
            EarlyPredicate::InSet(vals) => {
                if let Some(fast) = eval_inset_fast(vals, vec, sel.as_ref())? {
                    fast
                } else if vals.is_empty() {
                    SelectivityVector::empty(len)
                } else {
                    let mut union_sel: Option<SelectivityVector> = None;
                    for sv in vals {
                        let rhs = Vector::new_constant(sv.clone(), len);
                        let part = goose_function::eval_cmp_selection_with_active(
                            vec,
                            BinaryOp::Eq,
                            &rhs,
                            sel.as_ref(),
                        )
                        .map_err(IoError::from_vector)?;
                        if part.active_count() > 0 {
                            union_sel = Some(match union_sel {
                                Some(u) => u.union(&part),
                                None => part,
                            });
                        }
                    }
                    union_sel.unwrap_or_else(|| SelectivityVector::empty(len))
                }
            }
        };
        if next.active_count() == 0 {
            return Ok(SelectivityVector::empty(len));
        }
        sel = Some(next);
    }

    Ok(sel.unwrap_or_else(|| SelectivityVector::all(len)))
}

fn eval_inset_fast(
    vals: &[ScalarValue],
    vec: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Option<SelectivityVector>, IoError> {
    let len = vec.len();
    if vals.is_empty() {
        return Ok(Some(SelectivityVector::empty(len)));
    }
    let Vector::Flat(flat) = vec else {
        return Ok(None);
    };
    let active_bm = active.and_then(|s| s.bitmap());

    match flat {
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            let mut targets: Vec<&str> = Vec::with_capacity(vals.len());
            for sv in vals {
                match sv {
                    ScalarValue::Utf8(s) => targets.push(s.as_str()),
                    ScalarValue::Null(_) => {}
                    _ => return Ok(None),
                }
            }
            if targets.is_empty() {
                return Ok(Some(SelectivityVector::empty(len)));
            }
            let vs = views.as_slice();
            let bm = if targets.len() <= 8 {
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| {
                    let s = vs[i].as_str(buffers);
                    targets.contains(&s)
                })
            } else {
                let set: TableSet<&str> = targets.into_iter().collect();
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| {
                    set.contains(vs[i].as_str(buffers))
                })
            };
            Ok(Some(SelectivityVector::from_bitmap(bm)))
        }
        FlatVector::Int32 { values, nulls } | FlatVector::Date32 { values, nulls } => {
            let mut targets: Vec<i32> = Vec::with_capacity(vals.len());
            for sv in vals {
                match sv {
                    ScalarValue::Int32(x) | ScalarValue::Date32(x) => targets.push(*x),
                    ScalarValue::Int64(x) => {
                        if let Ok(x32) = i32::try_from(*x) {
                            targets.push(x32);
                        }
                    }
                    ScalarValue::Null(_) => {}
                    _ => return Ok(None),
                }
            }
            if targets.is_empty() {
                return Ok(Some(SelectivityVector::empty(len)));
            }
            let slice = values.as_slice();
            let bm = if targets.len() <= 8 {
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| {
                    let v = slice[i];
                    targets.contains(&v)
                })
            } else {
                let set: TableSet<i32> = targets.into_iter().collect();
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| set.contains(&slice[i]))
            };
            Ok(Some(SelectivityVector::from_bitmap(bm)))
        }
        FlatVector::Int64 { values, nulls } | FlatVector::TimestampMicros { values, nulls } => {
            let mut targets: Vec<i64> = Vec::with_capacity(vals.len());
            for sv in vals {
                match sv {
                    ScalarValue::Int64(x) | ScalarValue::TimestampMicros(x) => targets.push(*x),
                    ScalarValue::Int32(x) | ScalarValue::Date32(x) => targets.push(*x as i64),
                    ScalarValue::Null(_) => {}
                    _ => return Ok(None),
                }
            }
            if targets.is_empty() {
                return Ok(Some(SelectivityVector::empty(len)));
            }
            let slice = values.as_slice();
            let bm = if targets.len() <= 8 {
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| {
                    let v = slice[i];
                    targets.contains(&v)
                })
            } else {
                let set: TableSet<i64> = targets.into_iter().collect();
                eval_words_mask(len, active_bm, nulls.as_ref(), |i| set.contains(&slice[i]))
            };
            Ok(Some(SelectivityVector::from_bitmap(bm)))
        }
        _ => Ok(None),
    }
}

#[inline]
fn eval_words_mask(
    len: usize,
    active_bm: Option<&Bitmap>,
    nulls_bm: Option<&Bitmap>,
    mut pred: impl FnMut(usize) -> bool,
) -> Bitmap {
    let nw = len.div_ceil(64);
    let mut words = MutableBuffer::<u64>::with_capacity(nw);
    let full_chunks = len / 64;
    for w_idx in 0..full_chunks {
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => u64::MAX,
        };
        if base_mask == 0 {
            words.push(0);
            continue;
        }
        let base = w_idx * 64;
        let mut word = 0u64;
        if active_bm.is_none() && nulls_bm.is_none() {
            for bit in 0..64 {
                word |= u64::from(pred(base + bit)) << bit;
            }
        } else {
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
        }
        words.push(word);
    }
    let tail = len % 64;
    if tail != 0 {
        let w_idx = full_chunks;
        let base_mask = match (active_bm, nulls_bm) {
            (Some(a), Some(n)) => a.get_word(w_idx) & n.get_word(w_idx),
            (Some(a), None) => a.get_word(w_idx),
            (None, Some(n)) => n.get_word(w_idx),
            (None, None) => (1u64 << tail) - 1,
        };
        if base_mask == 0 {
            words.push(0);
        } else {
            let base = full_chunks * 64;
            let mut word = 0u64;
            let mut rem = base_mask;
            while rem != 0 {
                let bit = rem.trailing_zeros() as usize;
                rem &= rem - 1;
                word |= u64::from(pred(base + bit)) << bit;
            }
            words.push(word);
        }
    }
    Bitmap::from_raw_words(words.freeze(), len)
}
