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

//! Format-agnostic single-column early predicates and active-row evaluators shared across storage
//! format decoders and skip-index pruners.

use std::borrow::Cow;

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;

pub use crate::membership::MembershipSet;
pub use crate::membership::ValueSet;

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

/// Bound the work of hashing literals for each surviving stripe or row group.
pub const MAX_BLOOM_PROBES: usize = 64;

impl EarlyPredicate {
    /// All literals needed to rule out this conjunct, in the column's type. Borrow the
    /// original slice unless an exact numeric conversion or zero normalization is needed.
    /// A NULL, NaN or incompatible literal invalidates the entire list.
    pub fn bloom_probes(
        &self,
        column: &DataType,
        max_probes: usize,
    ) -> Option<Cow<'_, [ScalarValue]>> {
        let values = match self {
            Self::Cmp {
                op: BinaryOp::Eq,
                lit,
            } => std::slice::from_ref(lit),
            Self::InSet(values) => values.as_slice(),
            _ => return None,
        };
        if values.is_empty() || values.len() > max_probes {
            return None;
        }
        let mut probes = Cow::Borrowed(values);
        for (i, value) in values.iter().enumerate() {
            let source = value.data_type();
            if value.is_null() || crate::stats::is_nan(value) {
                return None;
            }
            if source != *column {
                if !source.is_numeric() || !column.is_numeric() {
                    return None;
                }
                let converted = value.cast_to(column).ok()?;
                if !converted.sql_partial_cmp(value)?.is_eq() {
                    return None;
                }
                probes.to_mut()[i] = converted;
            }
            match &probes[i] {
                ScalarValue::Float32(f) if f.to_bits() == (-0.0f32).to_bits() => {
                    probes.to_mut()[i] = ScalarValue::Float32(0.0);
                }
                ScalarValue::Float64(f) if f.to_bits() == (-0.0f64).to_bits() => {
                    probes.to_mut()[i] = ScalarValue::Float64(0.0);
                }
                _ => {}
            }
        }
        Some(probes)
    }
}

fn from_function_error(error: exn::Exn<crate::FunctionError>) -> exn::Exn<IoError> {
    let cause = IoError::new(error.code, error.message.clone());
    error.raise(cause)
}

/// An [`EarlyPredicate`] prepared for one column type.
///
/// Compiling once and evaluating every page of a column avoids rebuilding `IN`-list sets.
#[derive(Clone, Debug)]
pub enum CompiledEarlyPredicate<'a> {
    /// Needs no preparation.
    Direct(&'a EarlyPredicate),
    InSet(MembershipSet<'a>),
}

impl<'a> CompiledEarlyPredicate<'a> {
    pub fn new(pred: &'a EarlyPredicate, column: &DataType) -> Self {
        match pred {
            EarlyPredicate::InSet(values) => Self::InSet(MembershipSet::new(values, column)),
            _ => Self::Direct(pred),
        }
    }
}

/// Compiles `preds` for vectors of type `column`.
pub fn compile_early_predicates<'a>(
    preds: impl IntoIterator<Item = &'a EarlyPredicate>,
    column: &DataType,
) -> Vec<CompiledEarlyPredicate<'a>> {
    preds
        .into_iter()
        .map(|pred| CompiledEarlyPredicate::new(pred, column))
        .collect()
}

/// Evaluates `preds` in order on `vec`, intersecting with `initial_active` when supplied.
pub fn eval_early_predicates(
    preds: &[EarlyPredicate],
    vec: &Vector,
    initial_active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, IoError> {
    let compiled = compile_early_predicates(preds, &vec.data_type());
    eval_compiled_early_predicates(&compiled, vec, initial_active)
}

/// Evaluates compiled predicates in order on `vec`, intersecting with `initial_active` when
/// supplied.
pub fn eval_compiled_early_predicates(
    preds: &[CompiledEarlyPredicate<'_>],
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
            CompiledEarlyPredicate::Direct(pred) => eval_direct(pred, vec, sel.as_ref())?,
            CompiledEarlyPredicate::InSet(set) => set
                .select(vec, sel.as_ref())
                .map_err(IoError::from_vector)?,
        };
        if next.active_count() == 0 {
            return Ok(SelectivityVector::empty(len));
        }
        sel = Some(next);
    }

    Ok(sel.unwrap_or_else(|| SelectivityVector::all(len)))
}

fn eval_direct(
    pred: &EarlyPredicate,
    vec: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<SelectivityVector, IoError> {
    let len = vec.len();
    Ok(match pred {
        EarlyPredicate::IsNull | EarlyPredicate::IsNotNull => {
            let want_null = matches!(pred, EarlyPredicate::IsNull);
            let mut bits = MutableBitmap::new();
            for i in 0..len {
                bits.push(active.is_none_or(|s| s.is_selected(i)) && vec.is_null(i) == want_null);
            }
            SelectivityVector::from_bitmap(bits.freeze())
        }
        EarlyPredicate::Runtime(rf) => rf.eval_on_vector(vec, active),
        EarlyPredicate::Like(pattern) | EarlyPredicate::NotLike(pattern) => {
            let input = vec
                .view::<goose_vector::Utf8Type>()
                .ok_or_else(|| IoError::type_mismatch("LIKE requires a UTF8 column"))?;
            let result = crate::string::match_literal_like(input, pattern, false, active)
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
            crate::eval_cmp_selection_with_active(vec, *op, &rhs, active)
                .map_err(IoError::from_vector)?
        }
        EarlyPredicate::Between { low, high } => {
            crate::eval_between_selection(vec, low, high, active).map_err(IoError::from_vector)?
        }
        EarlyPredicate::InSet(values) => MembershipSet::new(values, &vec.data_type())
            .select(vec, active)
            .map_err(IoError::from_vector)?,
    })
}

/// True when no key of the complete sorted join-key set `keys` falls inside `[lo, hi]`, so
/// interior gaps between sparse keys can prune units covered by the filter's outer bounds.
pub fn sparse_keys_exclude(keys: &[i64], lo: i64, hi: i64) -> bool {
    lo <= hi
        && keys
            .get(keys.partition_point(|k| *k < lo))
            .is_none_or(|k| *k > hi)
}

/// Scalar-bound wrapper over [`sparse_keys_exclude`] for `Int32` and `Int64` metadata bounds.
/// Missing, incompatible, or reversed bounds never exclude a unit.
pub fn sparse_keys_exclude_scalars(keys: &[i64], low: &ScalarValue, high: &ScalarValue) -> bool {
    let (lo, hi) = match (low, high) {
        (ScalarValue::Int32(a), ScalarValue::Int32(b)) => (i64::from(*a), i64::from(*b)),
        (ScalarValue::Int64(a), ScalarValue::Int64(b)) => (*a, *b),
        _ => return false,
    };
    sparse_keys_exclude(keys, lo, hi)
}
