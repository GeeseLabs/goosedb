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

//! Vectorization combinators that respect active rows.
//!
//! Every combinator accepts `active: Option<&SelectivityVector>` and guarantees that
//! unselected lanes (`!sel.is_selected(i)`) NEVER invoke the inner scalar function `f`.
//! This prevents spurious division-by-zero, `i64::MIN / -1`, checked-cast, or `DATE_ADD`
//! overflows on masked-out rows in `CASE` arms and short-circuited `AND` predicates.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::ConcreteDatum;
use goose_vector::ConcreteFlatVectorBuilder;
use goose_vector::ConcreteFlatView;
use goose_vector::ConcreteType;
use goose_vector::FlatVector;
use goose_vector::InfallibleFlatVectorBuilder;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::VectorView;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::error::FunctionError;

/// At or below one quarter density, build only selected slots and scatter them
/// back into a zeroed flat result. Keep the dense path under scratch pressure.
pub(crate) struct OutputRows<'a> {
    len: usize,
    active: Option<&'a SelectivityVector>,
    compact: bool,
    _scratch: EvalScratchGuard,
}

impl<'a> OutputRows<'a> {
    pub(crate) fn new(len: usize, active: Option<&'a SelectivityVector>, ty: &DataType) -> Self {
        let mut scratch = EvalScratchGuard::default();
        let active = active.filter(|s| !s.is_all_selected());
        let compact = active.is_some_and(|s| {
            let n = s.active_count();
            n <= len / 4
                && scratch
                    .try_reserve_total(
                        n.saturating_mul(ty.nominal_byte_width())
                            .saturating_add(n.div_ceil(64) * size_of::<u64>()),
                    )
                    .is_ok()
        });
        Self {
            len,
            active,
            compact,
            _scratch: scratch,
        }
    }

    pub(crate) fn capacity(&self) -> usize {
        self.sparse()
            .map_or(self.len, SelectivityVector::active_count)
    }

    pub(crate) fn sparse(&self) -> Option<&SelectivityVector> {
        self.active.filter(|_| self.compact)
    }

    // Builders that admit their own storage charge only the compact slots.
    // The scratch guard covers those slots while the full output is allocated.
    pub(crate) fn reserve_expansion(
        &self,
        ty: &DataType,
    ) -> exn::Result<(), goose_vector::VectorError> {
        if self.compact {
            let extra = self.len - self.capacity();
            let width = match ty {
                DataType::Utf8 | DataType::Binary => size_of::<goose_vector::StringView>(),
                _ => ty.nominal_byte_width(),
            };
            goose_vector::eval_memory::try_reserve_eval_bytes(
                extra
                    .saturating_mul(width)
                    .saturating_add(extra.div_ceil(8)),
            )?;
        }
        Ok(())
    }

    pub(crate) fn finish(self, mut flat: FlatVector) -> Vector {
        let Some(rows) = self.sparse() else {
            return Vector::Flat(flat);
        };
        let mut valid = MutableBitmap::new_all_unset(self.len);
        for (i, row) in rows.iter_selected().enumerate() {
            if !flat.is_null(i) {
                valid.set(row);
            }
        }
        // Move only fixed-size slots. String buffers and variant arenas stay shared.
        macro_rules! scatter {
            ($slots:ident) => {{
                let mut out = MutableBuffer::zeroed(self.len);
                for (i, row) in rows.iter_selected().enumerate() {
                    out[row] = $slots[i];
                }
                *$slots = out.freeze();
            }};
        }
        goose_vector::match_primitive_types!(|Kind, Prim| match &mut flat {
            #(FlatVector::Kind { values, .. } => scatter!(values),)*
            FlatVector::Decimal128 { values, .. } => scatter!(values),
            FlatVector::Utf8 { views, .. } => scatter!(views),
            FlatVector::Binary { views, .. } => scatter!(views),
            FlatVector::Variant { slices, .. } => scatter!(slices),
            FlatVector::Boolean { values, .. } => {
                let mut out = MutableBitmap::new_all_unset(self.len);
                for (i, row) in rows.iter_selected().enumerate() {
                    out.set_val(row, values.is_set(i));
                }
                *values = out.freeze();
            }
        });
        Vector::Flat(flat.with_validity(Some(valid.freeze())))
    }
}

macro_rules! append_rows {
    ($rows:ident, $null:expr, |$i:ident| $append:block) => {
        if let Some(active) = $rows.active {
            let mut next = 0;
            for $i in active.iter_selected() {
                if !$rows.compact {
                    for _ in next..$i {
                        $null;
                    }
                    next = $i + 1;
                }
                $append
            }
            if !$rows.compact {
                for _ in next..$rows.len {
                    $null;
                }
            }
        } else {
            for $i in 0..$rows.len {
                $append
            }
        }
    };
}

#[inline]
fn has_no_active_rows(len: usize, active: Option<&SelectivityVector>) -> bool {
    len == 0 || active.is_some_and(|sel| sel.is_empty_selection())
}

#[inline]
fn empty_null_vector<T: ConcreteType>(len: usize, meta: T::Meta) -> Vector {
    Vector::new_null(T::data_type_with_meta(meta), len)
}

/// The caller has already ruled out an empty selection before evaluating the callback.
fn folded_constant<T: ConcreteType>(
    value: Option<T::Datum>,
    len: usize,
    meta: T::Meta,
    active: Option<&SelectivityVector>,
) -> Vector {
    let scalar = match value {
        Some(d) => d.upcast(meta),
        None => ScalarValue::Null(T::data_type_with_meta(meta)),
    };
    Vector::new_constant(scalar, len)
        .with_active_rows(active.and_then(SelectivityVector::bitmap))
        .expect("masked folded constant")
}

fn folded_constant_fallible<T: ConcreteType>(
    value: Option<T::Datum>,
    len: usize,
    meta: T::Meta,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let scalar = match value {
        Some(d) => d.upcast(meta),
        None => ScalarValue::Null(T::data_type_with_meta(meta)),
    };
    Vector::new_constant(scalar, len)
        .with_active_rows(active.and_then(SelectivityVector::bitmap))
        .map_err(FunctionError::from_vector)
}

macro_rules! with_getter {
    ($input:expr, $get:ident => $body:expr) => {
        match $input {
            VectorView::Flat(flat) => {
                let $get = |row| flat.get(row);
                $body
            }
            VectorView::Const { value, .. } => {
                let $get = |_| value;
                $body
            }
            VectorView::Dictionary {
                values,
                indices,
                nulls,
            } => {
                let $get = |row: usize| {
                    if nulls.is_some_and(|valid| !valid.is_set(row)) {
                        None
                    } else {
                        values.get(indices[row] as usize)
                    }
                };
                $body
            }
        }
    };
}

pub fn vectorize_1<I, O, F>(
    arg: VectorView<'_, I>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> Vector
where
    I: ConcreteType,
    O: ConcreteType,
    O::Builder: InfallibleFlatVectorBuilder,
    F: FnMut(I::DatumRef<'_>) -> O::Datum,
{
    vectorize_1_nullable::<I, O, _>(arg, active, out_meta, |value| value.map(&mut f))
}

pub fn vectorize_1_fallible<I, O, F>(
    arg: VectorView<'_, I>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> exn::Result<Vector, FunctionError>
where
    I: ConcreteType,
    O: ConcreteType,
    F: FnMut(I::DatumRef<'_>) -> exn::Result<O::Datum, FunctionError>,
{
    vectorize_1_nullable_fallible::<I, O, _>(arg, active, out_meta, |value| {
        value.map(&mut f).transpose()
    })
}

pub fn vectorize_1_nullable<I, O, F>(
    arg: VectorView<'_, I>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> Vector
where
    I: ConcreteType,
    O: ConcreteType,
    O::Builder: InfallibleFlatVectorBuilder,
    F: FnMut(Option<I::DatumRef<'_>>) -> Option<O::Datum>,
{
    let len = arg.len();
    if has_no_active_rows(len, active) {
        return empty_null_vector::<O>(len, out_meta);
    }
    if let VectorView::Const { value, .. } = arg {
        let out_val = f(value);
        return folded_constant::<O>(out_val, len, out_meta, active);
    }
    let rows = OutputRows::new(len, active, &O::data_type_with_meta(out_meta));
    let mut builder = O::Builder::with_capacity_and_meta(rows.capacity(), out_meta);
    with_getter!(arg, get => {
        append_rows!(rows, builder.append_null(), |i| {
            match f(get(i)) {
                Some(value) => builder.append(value.as_ref()),
                None => builder.append_null(),
            }
        });
    });
    rows.finish(builder.finish())
}

pub fn vectorize_1_nullable_fallible<I, O, F>(
    arg: VectorView<'_, I>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> exn::Result<Vector, FunctionError>
where
    I: ConcreteType,
    O: ConcreteType,
    F: FnMut(Option<I::DatumRef<'_>>) -> exn::Result<Option<O::Datum>, FunctionError>,
{
    let len = arg.len();
    if has_no_active_rows(len, active) {
        return Ok(empty_null_vector::<O>(len, out_meta));
    }
    if let VectorView::Const { value, .. } = arg {
        let out_val = f(value)?;
        return folded_constant_fallible::<O>(out_val, len, out_meta, active);
    }
    let rows = OutputRows::new(len, active, &O::data_type_with_meta(out_meta));
    let mut builder = O::Builder::with_capacity_and_meta(rows.capacity(), out_meta);
    with_getter!(arg, get => {
        append_rows!(rows, builder.append_null(), |i| {
            match f(get(i))? {
                Some(value) => builder.try_append(value.as_ref()).map_err(FunctionError::from_vector)?,
                None => builder.append_null(),
            }
        });
    });
    Ok(rows.finish(builder.try_finish().map_err(FunctionError::from_vector)?))
}

pub fn vectorize_2<L, R, O, F>(
    lhs: VectorView<'_, L>,
    rhs: VectorView<'_, R>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> Vector
where
    L: ConcreteType,
    R: ConcreteType,
    O: ConcreteType,
    O::Builder: InfallibleFlatVectorBuilder,
    F: FnMut(L::DatumRef<'_>, R::DatumRef<'_>) -> O::Datum,
{
    vectorize_2_nullable::<L, R, O, _>(lhs, rhs, active, out_meta, |l, r| {
        l.zip(r).map(|(l, r)| f(l, r))
    })
}

pub fn vectorize_2_fallible<L, R, O, F>(
    lhs: VectorView<'_, L>,
    rhs: VectorView<'_, R>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> exn::Result<Vector, FunctionError>
where
    L: ConcreteType,
    R: ConcreteType,
    O: ConcreteType,
    F: FnMut(L::DatumRef<'_>, R::DatumRef<'_>) -> exn::Result<O::Datum, FunctionError>,
{
    vectorize_2_nullable_fallible::<L, R, O, _>(lhs, rhs, active, out_meta, |l, r| {
        l.zip(r).map(|(l, r)| f(l, r)).transpose()
    })
}

pub fn vectorize_2_nullable<L, R, O, F>(
    lhs: VectorView<'_, L>,
    rhs: VectorView<'_, R>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> Vector
where
    L: ConcreteType,
    R: ConcreteType,
    O: ConcreteType,
    O::Builder: InfallibleFlatVectorBuilder,
    F: FnMut(Option<L::DatumRef<'_>>, Option<R::DatumRef<'_>>) -> Option<O::Datum>,
{
    let len = lhs.len();
    if has_no_active_rows(len, active) {
        return empty_null_vector::<O>(len, out_meta);
    }
    if let (VectorView::Const { value: lv, .. }, VectorView::Const { value: rv, .. }) = (lhs, rhs) {
        let out_val = f(lv, rv);
        return folded_constant::<O>(out_val, len, out_meta, active);
    }
    let rows = OutputRows::new(len, active, &O::data_type_with_meta(out_meta));
    let mut builder = O::Builder::with_capacity_and_meta(rows.capacity(), out_meta);
    with_getter!(lhs, get_left => with_getter!(rhs, get_right => {
        append_rows!(rows, builder.append_null(), |i| {
            match f(get_left(i), get_right(i)) {
                Some(value) => builder.append(value.as_ref()),
                None => builder.append_null(),
            }
        });
    }));
    rows.finish(builder.finish())
}

pub fn vectorize_2_nullable_fallible<L, R, O, F>(
    lhs: VectorView<'_, L>,
    rhs: VectorView<'_, R>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> exn::Result<Vector, FunctionError>
where
    L: ConcreteType,
    R: ConcreteType,
    O: ConcreteType,
    F: FnMut(
        Option<L::DatumRef<'_>>,
        Option<R::DatumRef<'_>>,
    ) -> exn::Result<Option<O::Datum>, FunctionError>,
{
    let len = lhs.len();
    if has_no_active_rows(len, active) {
        return Ok(empty_null_vector::<O>(len, out_meta));
    }
    if let (VectorView::Const { value: lv, .. }, VectorView::Const { value: rv, .. }) = (lhs, rhs) {
        let out_val = f(lv, rv)?;
        return folded_constant_fallible::<O>(out_val, len, out_meta, active);
    }
    let rows = OutputRows::new(len, active, &O::data_type_with_meta(out_meta));
    let mut builder = O::Builder::with_capacity_and_meta(rows.capacity(), out_meta);
    with_getter!(lhs, get_left => with_getter!(rhs, get_right => {
        append_rows!(rows, builder.append_null(), |i| {
            match f(get_left(i), get_right(i))? {
                Some(value) => builder.try_append(value.as_ref()).map_err(FunctionError::from_vector)?,
                None => builder.append_null(),
            }
        });
    }));
    Ok(rows.finish(builder.try_finish().map_err(FunctionError::from_vector)?))
}

pub fn vectorize_3_fallible<A, B, C, O, F>(
    a: VectorView<'_, A>,
    b: VectorView<'_, B>,
    c: VectorView<'_, C>,
    active: Option<&SelectivityVector>,
    out_meta: O::Meta,
    mut f: F,
) -> exn::Result<Vector, FunctionError>
where
    A: ConcreteType,
    B: ConcreteType,
    C: ConcreteType,
    O: ConcreteType,
    F: FnMut(
        A::DatumRef<'_>,
        B::DatumRef<'_>,
        C::DatumRef<'_>,
    ) -> exn::Result<O::Datum, FunctionError>,
{
    let len = a.len();
    if has_no_active_rows(len, active) {
        return Ok(empty_null_vector::<O>(len, out_meta));
    }
    if let (
        VectorView::Const { value: av, .. },
        VectorView::Const { value: bv, .. },
        VectorView::Const { value: cv, .. },
    ) = (a, b, c)
    {
        let out_val = match (av, bv, cv) {
            (Some(av), Some(bv), Some(cv)) => Some(f(av, bv, cv)?),
            _ => None,
        };
        return folded_constant_fallible::<O>(out_val, len, out_meta, active);
    }
    // Two fixed parameters leave a unary operation. Dispatch on the
    // remaining vector once and preserve the unary kernel's null and mask handling.
    if let (
        VectorView::Const {
            value: Some(av), ..
        },
        VectorView::Const {
            value: Some(bv), ..
        },
    ) = (a, b)
        && c.len() == len
    {
        return vectorize_1_fallible::<C, O, _>(c, active, out_meta, |cv| f(av, bv, cv));
    }
    let rows = OutputRows::new(len, active, &O::data_type_with_meta(out_meta));
    let mut builder = O::Builder::with_capacity_and_meta(rows.capacity(), out_meta);
    append_rows!(rows, builder.append_null(), |i| {
        match (a.get(i), b.get(i), c.get(i)) {
            (Some(av), Some(bv), Some(cv)) => {
                let out = f(av, bv, cv)?;
                builder
                    .try_append(out.as_ref())
                    .map_err(FunctionError::from_vector)?;
            }
            _ => builder.append_null(),
        }
    });
    Ok(rows.finish(builder.try_finish().map_err(FunctionError::from_vector)?))
}

/// Evaluate a scalar row callback over the active lanes, preserving constant vectors.
pub(crate) fn eval_masked_scalar(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out_type: &DataType,
    len: usize,
    mut eval: impl FnMut(&[ScalarValue]) -> exn::Result<ScalarValue, FunctionError>,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(|s| s.is_empty_selection()) {
        return Ok(Vector::new_null(out_type.clone(), len));
    }
    if !args.is_empty() && args.iter().all(|v| matches!(v, Vector::Constant(_))) {
        let row: Vec<ScalarValue> = args.iter().map(|v| v.get_scalar(0)).collect();
        let val = eval(&row)?;
        return Vector::new_constant(val, len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    let rows = OutputRows::new(len, active, out_type);
    rows.reserve_expansion(out_type)
        .map_err(FunctionError::from_vector)?;
    let mut row = Vec::with_capacity(args.len());
    match out_type {
        DataType::Utf8 => {
            let mut builder = goose_vector::StringViewBuilder::try_with_capacity(rows.capacity())
                .map_err(FunctionError::from_vector)?;
            append_rows!(rows, builder.append_null(), |i| {
                row.clear();
                row.extend(args.iter().map(|v| v.get_scalar(i)));
                match eval(&row)? {
                    ScalarValue::Utf8(s) => builder
                        .try_append_str(&s)
                        .map_err(FunctionError::from_vector)?,
                    ScalarValue::Null(_) => builder.append_null(),
                    other => builder
                        .try_append_str(&other.to_string())
                        .map_err(FunctionError::from_vector)?,
                }
            });
            return Ok(rows.finish(builder.finish()));
        }
        DataType::Binary => {
            let mut builder = goose_vector::BinaryViewBuilder::try_with_capacity(rows.capacity())
                .map_err(FunctionError::from_vector)?;
            append_rows!(rows, builder.append_null(), |i| {
                row.clear();
                row.extend(args.iter().map(|v| v.get_scalar(i)));
                match eval(&row)? {
                    ScalarValue::Binary(b) => {
                        builder.try_append(&b).map_err(FunctionError::from_vector)?
                    }
                    ScalarValue::Null(_) => builder.append_null(),
                    other => exn::bail!(FunctionError::type_mismatch(format!(
                        "Expected binary output, got {}",
                        other.data_type()
                    ))),
                }
            });
            return Ok(rows.finish(builder.finish()));
        }
        _ => {}
    }
    let mut out = Vec::with_capacity(rows.capacity());
    append_rows!(rows, out.push(ScalarValue::Null(out_type.clone())), |i| {
        row.clear();
        row.extend(args.iter().map(|v| v.get_scalar(i)));
        out.push(eval(&row)?);
    });
    match Vector::from_scalars(out_type, &out).map_err(FunctionError::from_vector)? {
        Vector::Flat(flat) => Ok(rows.finish(flat)),
        Vector::Constant(c) => Ok(Vector::Constant(c.with_len(len))),
        Vector::Dictionary(_) => unreachable!("scalar builder returns flat or constant"),
    }
}
