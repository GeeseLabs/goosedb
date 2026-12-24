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

//! Concrete type, vector, builder, and range traits for the
//! [`Vector`] / [`FlatVector`] representation, plus stable `macroweave` type-dispatch macros.

use std::hash::Hash;
use std::marker::PhantomData;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
use goose_ir::VariantValue;
pub use goose_ir::types::OrderedF32;
pub use goose_ir::types::OrderedF64;

use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::buffer::MutableBuffer;
use crate::vector::BinaryView;
use crate::vector::BinaryViewBuilder;
use crate::vector::FlatVector;
use crate::vector::StringBuffer;
use crate::vector::StringView;
use crate::vector::StringViewBuilder;
use crate::vector::VariantSlice;
use crate::vector::VariantVectorBuilder;
use crate::vector::Vector;

/// Nullable value-range summary for zone-map / min-max range evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NullRange<R> {
    AllNull,
    Range { range: R, contains_null: bool },
}

impl<R> NullRange<R> {
    pub fn new(range: R, contains_null: bool) -> Self {
        Self::Range {
            range,
            contains_null,
        }
    }

    pub fn non_null(range: R) -> Self {
        Self::Range {
            range,
            contains_null: false,
        }
    }

    pub fn all_null() -> Self {
        Self::AllNull
    }

    pub fn contains_null(&self) -> bool {
        match self {
            Self::AllNull => true,
            Self::Range { contains_null, .. } => *contains_null,
        }
    }

    pub fn range(&self) -> Option<&R> {
        match self {
            Self::AllNull => None,
            Self::Range { range, .. } => Some(range),
        }
    }
}

/// Dynamically-typed range summary across all Goose scalar types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DataRange {
    Boolean(NullRange<(bool, bool)>),
    Int32(NullRange<(i32, i32)>),
    Int8(NullRange<(i8, i8)>),
    Int16(NullRange<(i16, i16)>),
    UInt8(NullRange<(u8, u8)>),
    UInt16(NullRange<(u16, u16)>),
    UInt32(NullRange<(u32, u32)>),
    UInt64(NullRange<(u64, u64)>),
    Int64(NullRange<(i64, i64)>),
    Float32(NullRange<(OrderedF32, OrderedF32)>),
    Float64(NullRange<(OrderedF64, OrderedF64)>),
    Decimal128 {
        precision: u8,
        scale: i8,
        range: NullRange<(i128, i128)>,
    },
    Date32(NullRange<(i32, i32)>),
    TimestampMicros(NullRange<(i64, i64)>),
    Utf8(NullRange<(String, String)>),
    Binary(NullRange<(Vec<u8>, Vec<u8>)>),
    Variant(NullRange<(VariantValue, VariantValue)>),
    Null,
}

// These range variants have a single tuple field. Floats wrap each bound for total ordering.
macro_rules! range_kinds {
    ($kind:ident, [$($extra:ident),*], $($body:tt)*) => {
        macroweave::splice!($kind in [Boolean, Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Date32, TimestampMicros, Utf8, Binary, Variant $(, $extra)*] { $($body)* })
    };
}
impl DataRange {
    pub fn downcast<T: ConcreteType>(self) -> Option<(NullRange<T::DataRange>, T::Meta)> {
        T::DataRange::downcast(self)
    }

    pub fn data_type(&self) -> DataType {
        range_kinds!(Kind, [Float32, Float64], match self {
            #(Self::Kind(_) => DataType::Kind,)*
            Self::Decimal128 { precision, scale, .. } => DataType::Decimal(*precision, *scale),
            Self::Null => DataType::Null,
        })
    }

    pub fn contains_null(&self) -> bool {
        range_kinds!(Kind, [Float32, Float64], match self {
            #(Self::Kind(r) => r.contains_null(),)*
            Self::Decimal128 { range, .. } => range.contains_null(),
            Self::Null => true,
        })
    }

    /// Constructs a singleton range from a constant.
    pub fn from_scalar(value: &ScalarValue) -> Self {
        let dt = value.data_type();
        if value.is_null() {
            Self::all_null(&dt)
        } else {
            Self::from_min_max(&dt, Some(value), Some(value), false)
                .expect("a non-null scalar has its own declared type")
        }
    }

    pub fn all_null(dt: &DataType) -> Self {
        range_kinds!(Kind, [Float32, Float64], match dt {
            #(DataType::Kind => Self::Kind(NullRange::AllNull),)*
            DataType::Decimal(p, s) => Self::Decimal128 {
                precision: *p, scale: *s, range: NullRange::AllNull,
            },
            DataType::Null => Self::Null,
            _ => unreachable!("unsupported DataType: {dt:?}"),
        })
    }

    /// Builds a range from optional min/max bounds and nullability.
    pub fn from_min_max(
        dt: &DataType,
        min: Option<&ScalarValue>,
        max: Option<&ScalarValue>,
        contains_null: bool,
    ) -> Option<Self> {
        let (min, max) = (min?, max?);
        range_kinds!(Kind, [], match (dt, min, max) {
            #((DataType::Kind, ScalarValue::Kind(lo), ScalarValue::Kind(hi)) =>
                Some(Self::Kind(NullRange::new((ToOwned::to_owned(lo), ToOwned::to_owned(hi)), contains_null))),)*
            (DataType::Float32, ScalarValue::Float32(lo), ScalarValue::Float32(hi)) =>
                Some(Self::Float32(NullRange::new((OrderedF32(*lo), OrderedF32(*hi)), contains_null))),
            (DataType::Float64, ScalarValue::Float64(lo), ScalarValue::Float64(hi)) =>
                Some(Self::Float64(NullRange::new((OrderedF64(*lo), OrderedF64(*hi)), contains_null))),
            (DataType::Decimal(p, s), ScalarValue::Decimal128(lo, lp, ls), ScalarValue::Decimal128(hi, hp, hs))
                if lp == p && ls == s && hp == p && hs == s => Some(Self::Decimal128 {
                    precision: *p, scale: *s, range: NullRange::new((*lo, *hi), contains_null),
                }),
            _ => None,
        })
    }

    /// Returns the scalar bounds and nullability for zone-map pruning.
    pub fn to_min_max(&self) -> (Option<ScalarValue>, Option<ScalarValue>, bool) {
        fn bounds<T>(
            r: &NullRange<(T, T)>,
            scalar: impl Fn(&T) -> ScalarValue,
        ) -> (Option<ScalarValue>, Option<ScalarValue>, bool) {
            match r {
                NullRange::Range {
                    range: (lo, hi),
                    contains_null,
                } => (Some(scalar(lo)), Some(scalar(hi)), *contains_null),
                NullRange::AllNull => (None, None, true),
            }
        }
        range_kinds!(Kind, [], match self {
            #(Self::Kind(r) => bounds(r, |v| ScalarValue::Kind(ToOwned::to_owned(v))),)*
            Self::Float32(r) => bounds(r, |v| ScalarValue::Float32(v.0)),
            Self::Float64(r) => bounds(r, |v| ScalarValue::Float64(v.0)),
            Self::Decimal128 { range, precision, scale } => bounds(range, |v| ScalarValue::Decimal128(*v, *precision, *scale)),
            Self::Null => (None, None, true),
        })
    }

    /// Returns `true` when this boolean range can strictly NEVER evaluate to `true`
    /// (i.e. all values are `false` or `NULL`).
    pub fn is_always_false_or_null(&self) -> bool {
        match self {
            Self::Boolean(NullRange::AllNull) | Self::Null => true,
            Self::Boolean(NullRange::Range { range: (_, hi), .. }) => !*hi,
            _ => false,
        }
    }
}

/// Type-level descriptor linking each Goose logical type to its concrete datum, borrowed datum,
/// zero-copy flat view, builder, range summary, and runtime type metadata (e.g. `(p, s)` for
/// `Decimal128`).
pub trait ConcreteType: Sized + 'static {
    type Datum: ConcreteDatum<Type = Self>;
    type DatumRef<'a>: ConcreteDatumRef<'a, Type = Self>;
    type FlatView<'a>: ConcreteFlatView<'a, Type = Self>;
    type Builder: ConcreteFlatVectorBuilder<Type = Self>;
    type DataRange: ConcreteRange<Type = Self>;
    type Meta: Copy + Clone + PartialEq + Eq + Default + std::fmt::Debug + Send + Sync + 'static;

    fn data_type_with_meta(meta: Self::Meta) -> DataType;

    fn default_data_type() -> DataType {
        Self::data_type_with_meta(Self::Meta::default())
    }

    fn meta_from_data_type(dt: &DataType) -> Option<Self::Meta>;
}

pub trait ConcreteDatum: Sized + Clone + 'static {
    type Type: ConcreteType<Datum = Self>;

    fn as_ref(&self) -> <Self::Type as ConcreteType>::DatumRef<'_>;
    fn downcast(v: ScalarValue) -> Option<Self>;
    fn upcast(self, meta: <Self::Type as ConcreteType>::Meta) -> ScalarValue;
}

pub trait ConcreteDatumRef<'a>: Sized + Copy {
    type Type: ConcreteType<DatumRef<'a> = Self>;

    fn to_owned(&self) -> <Self::Type as ConcreteType>::Datum;
    fn downcast(v: &'a ScalarValue) -> Option<Self>;
    fn upcast(&self, meta: <Self::Type as ConcreteType>::Meta) -> ScalarValue;
}

/// Zero-copy borrowed view over a typed [`FlatVector`].
pub trait ConcreteFlatView<'a>: Copy + Sized {
    type Type: ConcreteType<FlatView<'a> = Self>;

    fn meta(self) -> <Self::Type as ConcreteType>::Meta;
    fn len(self) -> usize;
    fn is_empty(self) -> bool {
        self.len() == 0
    }
    fn is_null(self, i: usize) -> bool;
    fn nulls(self) -> Option<&'a Bitmap>;
    fn get(self, i: usize) -> Option<<Self::Type as ConcreteType>::DatumRef<'a>>;
    fn borrow(v: &'a FlatVector) -> Option<Self>;
}

pub trait ConcreteFlatVectorBuilder: Sized + 'static {
    type Type: ConcreteType<Builder = Self>;

    fn with_capacity(capacity: usize) -> Self {
        Self::with_capacity_and_meta(capacity, <Self::Type as ConcreteType>::Meta::default())
    }

    fn with_capacity_and_meta(capacity: usize, meta: <Self::Type as ConcreteType>::Meta) -> Self;

    fn append_null(&mut self);

    fn try_append(
        &mut self,
        v: <Self::Type as ConcreteType>::DatumRef<'_>,
    ) -> exn::Result<(), crate::VectorError>;

    fn finish(self) -> FlatVector;

    fn try_finish(self) -> exn::Result<FlatVector, crate::VectorError> {
        Ok(self.finish())
    }

    #[inline]
    fn try_append_option(
        &mut self,
        v: Option<<Self::Type as ConcreteType>::DatumRef<'_>>,
    ) -> exn::Result<(), crate::VectorError> {
        match v {
            Some(v) => self.try_append(v),
            None => {
                self.append_null();
                Ok(())
            }
        }
    }
}

/// Extension trait for flat vector builders whose scalar append cannot fail
/// (fixed-width types and slab-backed byte builders). `VariantBuilderAdapter`
/// intentionally omits this trait so callers must use fallible `try_append`.
pub trait InfallibleFlatVectorBuilder: ConcreteFlatVectorBuilder {
    fn append(&mut self, v: <Self::Type as ConcreteType>::DatumRef<'_>);

    #[inline]
    fn append_option(&mut self, v: Option<<Self::Type as ConcreteType>::DatumRef<'_>>) {
        match v {
            Some(v) => self.append(v),
            None => self.append_null(),
        }
    }
}

pub trait ConcreteRange: Sized + 'static {
    type Type: ConcreteType<DataRange = Self>;

    fn downcast(v: DataRange) -> Option<(NullRange<Self>, <Self::Type as ConcreteType>::Meta)>;
    fn upcast(v: NullRange<Self>, meta: <Self::Type as ConcreteType>::Meta) -> DataRange;
    fn min(&self, meta: <Self::Type as ConcreteType>::Meta) -> Option<ScalarValue>;
    fn max(&self, meta: <Self::Type as ConcreteType>::Meta) -> Option<ScalarValue>;
}

/// Zero-copy borrowed typed view over a [`Vector`], preserving Flat, single-layer Dictionary,
/// and Constant encodings with zero buffer cloning or heap allocation.
pub enum VectorView<'a, T: ConcreteType> {
    Flat(T::FlatView<'a>),
    Dictionary {
        values: T::FlatView<'a>,
        indices: &'a [u32],
        nulls: Option<&'a Bitmap>,
    },
    Const {
        value: Option<T::DatumRef<'a>>,
        meta: T::Meta,
        len: usize,
    },
}

impl<'a, T: ConcreteType> Clone for VectorView<'a, T> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, T: ConcreteType> Copy for VectorView<'a, T> {}

impl<'a, T: ConcreteType> VectorView<'a, T> {
    #[inline]
    pub fn meta(self) -> T::Meta {
        match self {
            Self::Flat(v) => v.meta(),
            Self::Dictionary { values, .. } => values.meta(),
            Self::Const { meta, .. } => meta,
        }
    }

    #[inline]
    pub fn data_type(self) -> DataType {
        T::data_type_with_meta(self.meta())
    }

    #[inline]
    pub fn len(self) -> usize {
        match self {
            Self::Flat(v) => v.len(),
            Self::Dictionary { indices, .. } => indices.len(),
            Self::Const { len, .. } => len,
        }
    }

    #[inline]
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn is_null(self, i: usize) -> bool {
        match self {
            Self::Flat(v) => v.is_null(i),
            Self::Dictionary {
                values,
                indices,
                nulls,
            } => {
                if nulls.is_some_and(|n| !n.is_set(i)) {
                    return true;
                }
                values.is_null(indices[i] as usize)
            }
            Self::Const { value, len, .. } => {
                debug_assert!(i < len);
                value.is_none()
            }
        }
    }

    #[inline]
    pub fn may_have_nulls(self) -> bool {
        match self {
            Self::Flat(v) => v.nulls().is_some(),
            Self::Dictionary { values, nulls, .. } => nulls.is_some() || values.nulls().is_some(),
            Self::Const { value, .. } => value.is_none(),
        }
    }

    #[inline]
    pub fn get(self, i: usize) -> Option<T::DatumRef<'a>> {
        match self {
            Self::Flat(v) => v.get(i),
            Self::Dictionary {
                values,
                indices,
                nulls,
            } => {
                if nulls.is_some_and(|n| !n.is_set(i)) {
                    return None;
                }
                values.get(indices[i] as usize)
            }
            Self::Const { value, len, .. } => {
                debug_assert!(i < len);
                value
            }
        }
    }

    pub fn borrow(v: &'a Vector) -> Option<Self> {
        match v {
            Vector::Flat(f) => T::FlatView::borrow(f).map(Self::Flat),
            Vector::Dictionary(d) => Some(Self::Dictionary {
                values: T::FlatView::borrow(&d.values)?,
                indices: d.indices.as_slice(),
                nulls: d.nulls.as_ref(),
            }),
            Vector::Constant(c) => {
                let dt = c.value().data_type();
                if dt == DataType::Null {
                    return Some(Self::Const {
                        value: None,
                        meta: T::Meta::default(),
                        len: c.len,
                    });
                }
                let meta = T::meta_from_data_type(&dt)?;
                let value = if c.value().is_null() {
                    None
                } else {
                    Some(T::DatumRef::downcast(c.value())?)
                };
                Some(Self::Const {
                    value,
                    meta,
                    len: c.len,
                })
            }
        }
    }

    pub fn iter(self) -> impl DoubleEndedIterator<Item = Option<T::DatumRef<'a>>> + 'a {
        (0..self.len()).map(move |i| self.get(i))
    }
}

impl Vector {
    /// Borrows this polymorphic [`Vector`] as a zero-copy typed [`VectorView`].
    #[inline]
    pub fn view<T: ConcreteType>(&self) -> Option<VectorView<'_, T>> {
        VectorView::borrow(self)
    }
}

impl FlatVector {
    /// Borrows this [`FlatVector`] as a zero-copy typed `T::FlatView<'_>`.
    #[inline]
    pub fn view<T: ConcreteType>(&self) -> Option<T::FlatView<'_>> {
        T::FlatView::borrow(self)
    }
}

// ============================================================================
// Concrete Type Definitions & Arrow-Free Flat Vectors / Builders
// ============================================================================

macro_rules! impl_unit_meta_type {
    (
        $TypeName:ident,
        $DataVariant:ident,
        $Datum:ty,
        $DatumRef:ty,
        $FlatView:ty,
        $Builder:ty,
        $DataRange:ty
    ) => {
        impl ConcreteType for $TypeName {
            type Datum = $Datum;
            type DatumRef<'a> = $DatumRef;
            type FlatView<'a> = $FlatView;
            type Builder = $Builder;
            type DataRange = $DataRange;
            type Meta = ();

            fn data_type_with_meta(_meta: ()) -> DataType {
                DataType::$DataVariant
            }

            fn meta_from_data_type(dt: &DataType) -> Option<()> {
                matches!(dt, DataType::$DataVariant).then_some(())
            }
        }
    };
}

macro_rules! impl_tuple_range {
    ($TypeName:ident, $Variant:ident, $RangeElem:ty, $from_range:expr) => {
        impl ConcreteRange for ($RangeElem, $RangeElem) {
            type Type = $TypeName;
            fn downcast(v: DataRange) -> Option<(NullRange<Self>, ())> {
                match v {
                    DataRange::$Variant(r) => Some((r, ())),
                    DataRange::Null => Some((NullRange::AllNull, ())),
                    _ => None,
                }
            }
            fn upcast(v: NullRange<Self>, _meta: ()) -> DataRange {
                DataRange::$Variant(v)
            }
            fn min(&self, _meta: ()) -> Option<ScalarValue> {
                let f: fn(&$RangeElem) -> ScalarValue = $from_range;
                Some(f(&self.0))
            }
            fn max(&self, _meta: ()) -> Option<ScalarValue> {
                let f: fn(&$RangeElem) -> ScalarValue = $from_range;
                Some(f(&self.1))
            }
        }
    };
}

macro_rules! impl_struct_range {
    ($RangeStruct:ident, $Prim:ty, $TypeName:ident, $Variant:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $RangeStruct(pub $Prim, pub $Prim);

        impl ConcreteRange for $RangeStruct {
            type Type = $TypeName;
            fn downcast(v: DataRange) -> Option<(NullRange<Self>, ())> {
                match v {
                    DataRange::$Variant(NullRange::AllNull) | DataRange::Null => {
                        Some((NullRange::AllNull, ()))
                    }
                    DataRange::$Variant(NullRange::Range {
                        range: (lo, hi),
                        contains_null,
                    }) => Some((NullRange::new($RangeStruct(lo, hi), contains_null), ())),
                    _ => None,
                }
            }
            fn upcast(v: NullRange<Self>, _meta: ()) -> DataRange {
                match v {
                    NullRange::AllNull => DataRange::$Variant(NullRange::AllNull),
                    NullRange::Range {
                        range,
                        contains_null,
                    } => DataRange::$Variant(NullRange::new((range.0, range.1), contains_null)),
                }
            }
            fn min(&self, _meta: ()) -> Option<ScalarValue> {
                Some(ScalarValue::$Variant(self.0))
            }
            fn max(&self, _meta: ()) -> Option<ScalarValue> {
                Some(ScalarValue::$Variant(self.1))
            }
        }
    };
}

/// Boolean concrete type.
pub struct BooleanType;

#[derive(Clone, Copy, Debug)]
pub struct BooleanFlatView<'a> {
    pub values: &'a Bitmap,
    pub nulls: Option<&'a Bitmap>,
    pub len: usize,
}

pub struct BooleanBuilder {
    values: MutableBitmap,
    nulls: MutableBitmap,
    has_nulls: bool,
    len: usize,
}

impl_unit_meta_type!(
    BooleanType,
    Boolean,
    bool,
    bool,
    BooleanFlatView<'a>,
    BooleanBuilder,
    (bool, bool)
);

impl ConcreteDatum for bool {
    type Type = BooleanType;
    #[inline]
    fn as_ref(&self) -> bool {
        *self
    }
    fn downcast(v: ScalarValue) -> Option<Self> {
        match v {
            ScalarValue::Boolean(b) => Some(b),
            _ => None,
        }
    }
    fn upcast(self, _meta: ()) -> ScalarValue {
        ScalarValue::Boolean(self)
    }
}

impl<'a> ConcreteDatumRef<'a> for bool {
    type Type = BooleanType;
    #[inline]
    fn to_owned(&self) -> bool {
        *self
    }
    fn downcast(v: &'a ScalarValue) -> Option<Self> {
        match v {
            ScalarValue::Boolean(b) => Some(*b),
            _ => None,
        }
    }
    fn upcast(&self, _meta: ()) -> ScalarValue {
        ScalarValue::Boolean(*self)
    }
}

impl<'a> ConcreteFlatView<'a> for BooleanFlatView<'a> {
    type Type = BooleanType;
    #[inline]
    fn meta(self) {}
    #[inline]
    fn len(self) -> usize {
        self.len
    }
    #[inline]
    fn is_null(self, i: usize) -> bool {
        self.nulls.is_some_and(|n| !n.is_set(i))
    }
    #[inline]
    fn nulls(self) -> Option<&'a Bitmap> {
        self.nulls
    }
    #[inline]
    fn get(self, i: usize) -> Option<bool> {
        if self.is_null(i) {
            None
        } else {
            Some(self.values.is_set(i))
        }
    }
    fn borrow(v: &'a FlatVector) -> Option<Self> {
        match v {
            FlatVector::Boolean { values, nulls, len } => Some(Self {
                values,
                nulls: nulls.as_ref(),
                len: *len,
            }),
            _ => None,
        }
    }
}

impl ConcreteFlatVectorBuilder for BooleanBuilder {
    type Type = BooleanType;
    fn with_capacity_and_meta(capacity: usize, _meta: ()) -> Self {
        Self {
            values: MutableBitmap::with_capacity(capacity),
            nulls: MutableBitmap::with_capacity(capacity),
            has_nulls: false,
            len: 0,
        }
    }
    #[inline]
    fn append_null(&mut self) {
        self.has_nulls = true;
        self.values.push(false);
        self.nulls.push(false);
        self.len += 1;
    }
    #[inline]
    fn try_append(&mut self, v: bool) -> exn::Result<(), crate::VectorError> {
        self.append(v);
        Ok(())
    }
    fn finish(self) -> FlatVector {
        FlatVector::Boolean {
            values: self.values.freeze(),
            nulls: self.has_nulls.then(|| self.nulls.freeze()),
            len: self.len,
        }
    }
}

impl InfallibleFlatVectorBuilder for BooleanBuilder {
    #[inline]
    fn append(&mut self, v: bool) {
        self.values.push(v);
        self.nulls.push(true);
        self.len += 1;
    }
}

impl_tuple_range!(BooleanType, Boolean, bool, |v| ScalarValue::Boolean(*v));

// Generic primitive flat view & builder shared across integer, float, and temporal types.
#[derive(Debug)]
pub struct PrimFlatView<'a, T, P: Copy + Default + Send + Sync + 'static> {
    pub values: &'a [P],
    pub nulls: Option<&'a Bitmap>,
    _marker: PhantomData<T>,
}

impl<'a, T, P: Copy + Default + Send + Sync + 'static> Clone for PrimFlatView<'a, T, P> {
    #[inline]
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, T, P: Copy + Default + Send + Sync + 'static> Copy for PrimFlatView<'a, T, P> {}

impl<'a, T, P: Copy + Default + Send + Sync + 'static> PrimFlatView<'a, T, P> {
    #[inline]
    pub fn new(values: &'a [P], nulls: Option<&'a Bitmap>) -> Self {
        Self {
            values,
            nulls,
            _marker: PhantomData,
        }
    }

    #[inline]
    pub fn as_slice(self) -> &'a [P] {
        self.values
    }
}

pub struct PrimBuilder<T, P: Copy + Default + Send + Sync + 'static> {
    values: MutableBuffer<P>,
    nulls: MutableBitmap,
    has_nulls: bool,
    _marker: PhantomData<T>,
}

impl<T, P: Copy + Default + Send + Sync + 'static> PrimBuilder<T, P> {
    pub fn with_capacity_inner(capacity: usize) -> Self {
        Self {
            values: MutableBuffer::with_capacity(capacity),
            nulls: MutableBitmap::with_capacity(capacity),
            has_nulls: false,
            _marker: PhantomData,
        }
    }

    #[inline]
    pub fn push_null(&mut self) {
        self.has_nulls = true;
        self.values.push(P::default());
        self.nulls.push(false);
    }

    #[inline]
    pub fn push_value(&mut self, v: P) {
        self.values.push(v);
        self.nulls.push(true);
    }
}

macro_rules! impl_prim_concrete_core {
    ($TypeName:ident, $Variant:ident, $Prim:ty, $DataRange:ty, [$($derive:ident),*] $(, $doc:literal)?) => {
        $(#[doc = $doc])?
        pub struct $TypeName;

        #[derive(Debug, Clone, Copy, Default, PartialEq $(, $derive)*)]
        pub struct $Variant(pub $Prim);

        impl_unit_meta_type!(
            $TypeName,
            $Variant,
            $Variant,
            $Variant,
            PrimFlatView<'a, $TypeName, $Prim>,
            PrimBuilder<$TypeName, $Prim>,
            $DataRange
        );

        impl ConcreteDatum for $Variant {
            type Type = $TypeName;
            #[inline]
            fn as_ref(&self) -> Self {
                *self
            }
            fn downcast(v: ScalarValue) -> Option<Self> {
                match v {
                    ScalarValue::$Variant(x) => Some(Self(x)),
                    _ => None,
                }
            }
            fn upcast(self, _meta: ()) -> ScalarValue {
                ScalarValue::$Variant(self.0)
            }
        }

        impl<'a> ConcreteDatumRef<'a> for $Variant {
            type Type = $TypeName;
            #[inline]
            fn to_owned(&self) -> Self {
                *self
            }
            fn downcast(v: &'a ScalarValue) -> Option<Self> {
                match v {
                    ScalarValue::$Variant(x) => Some(Self(*x)),
                    _ => None,
                }
            }
            fn upcast(&self, _meta: ()) -> ScalarValue {
                ScalarValue::$Variant(self.0)
            }
        }

        impl<'a> ConcreteFlatView<'a> for PrimFlatView<'a, $TypeName, $Prim> {
            type Type = $TypeName;
            #[inline]
            fn meta(self) {}
            #[inline]
            fn len(self) -> usize {
                self.values.len()
            }
            #[inline]
            fn is_null(self, i: usize) -> bool {
                self.nulls.is_some_and(|n| !n.is_set(i))
            }
            #[inline]
            fn nulls(self) -> Option<&'a Bitmap> {
                self.nulls
            }
            #[inline]
            fn get(self, i: usize) -> Option<$Variant> {
                if self.is_null(i) {
                    None
                } else {
                    Some($Variant(self.values[i]))
                }
            }
            fn borrow(v: &'a FlatVector) -> Option<Self> {
                match v {
                    FlatVector::$Variant { values, nulls } => {
                        Some(Self::new(values.as_slice(), nulls.as_ref()))
                    }
                    _ => None,
                }
            }
        }

        impl ConcreteFlatVectorBuilder for PrimBuilder<$TypeName, $Prim> {
            type Type = $TypeName;
            fn with_capacity_and_meta(capacity: usize, _meta: ()) -> Self {
                Self::with_capacity_inner(capacity)
            }
            #[inline]
            fn append_null(&mut self) {
                self.push_null();
            }
            #[inline]
            fn try_append(&mut self, v: $Variant) -> exn::Result<(), crate::VectorError> {
                self.push_value(v.0);
                Ok(())
            }
            fn finish(self) -> FlatVector {
                FlatVector::$Variant {
                    values: self.values.freeze(),
                    nulls: self.has_nulls.then(|| self.nulls.freeze()),
                }
            }
        }

        impl InfallibleFlatVectorBuilder for PrimBuilder<$TypeName, $Prim> {
            #[inline]
            fn append(&mut self, v: $Variant) {
                self.push_value(v.0);
            }
        }
    };
}

macro_rules! impl_prim_concrete_type {
    ($TypeName:ident, $Variant:ident, $Prim:ty, $RangeElem:ty, $to_range:expr, $from_scalar:expr) => {
        impl_prim_concrete_core!($TypeName, $Variant, $Prim, ($RangeElem, $RangeElem), []);
        impl_tuple_range!($TypeName, $Variant, $RangeElem, $from_scalar);

        impl $Variant {
            #[inline]
            pub fn to_range_elem(self) -> $RangeElem {
                let f: fn($Prim) -> $RangeElem = $to_range;
                f(self.0)
            }
        }
    };
    ($TypeName:ident, $Variant:ident, $Prim:ty, range $RangeStruct:ident, $doc:literal) => {
        impl_struct_range!($RangeStruct, $Prim, $TypeName, $Variant);
        impl_prim_concrete_core!(
            $TypeName,
            $Variant,
            $Prim,
            $RangeStruct,
            [Eq, PartialOrd, Ord, Hash],
            $doc
        );
    };
}

impl_prim_concrete_type!(Int8Type, Int8, i8, i8, |v| v, |v| ScalarValue::Int8(*v));
impl_prim_concrete_type!(Int16Type, Int16, i16, i16, |v| v, |v| ScalarValue::Int16(
    *v
));
impl_prim_concrete_type!(UInt8Type, UInt8, u8, u8, |v| v, |v| ScalarValue::UInt8(*v));
impl_prim_concrete_type!(
    UInt16Type,
    UInt16,
    u16,
    u16,
    |v| v,
    |v| ScalarValue::UInt16(*v)
);
impl_prim_concrete_type!(
    UInt32Type,
    UInt32,
    u32,
    u32,
    |v| v,
    |v| ScalarValue::UInt32(*v)
);
impl_prim_concrete_type!(
    UInt64Type,
    UInt64,
    u64,
    u64,
    |v| v,
    |v| ScalarValue::UInt64(*v)
);
impl_prim_concrete_type!(Int32Type, Int32, i32, i32, |v| v, |v| ScalarValue::Int32(
    *v
));
impl_prim_concrete_type!(Int64Type, Int64, i64, i64, |v| v, |v| ScalarValue::Int64(
    *v
));
impl_prim_concrete_type!(Float32Type, Float32, f32, OrderedF32, OrderedF32, |v| {
    ScalarValue::Float32(v.0)
});
impl_prim_concrete_type!(Float64Type, Float64, f64, OrderedF64, OrderedF64, |v| {
    ScalarValue::Float64(v.0)
});
// Int32/Date32 both store i32 and Int64/TimestampMicros both store i64, so Date32 and
// TimestampMicros use distinct DataRange wrapper structs to keep ConcreteRange impls disjoint.
impl_prim_concrete_type!(
    Date32Type,
    Date32,
    i32,
    range Date32Range,
    "Date32 concrete type (days since Unix epoch)."
);
impl_prim_concrete_type!(
    TimestampMicrosType,
    TimestampMicros,
    i64,
    range TimestampRange,
    "TimestampMicros concrete type (microseconds since Unix epoch)."
);

/// Decimal128 concrete type carrying `(precision, scale)` runtime metadata alongside `i128`
/// unscaled coefficients.
pub struct Decimal128Type;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Decimal128(pub i128);

#[derive(Clone, Copy, Debug)]
pub struct Decimal128FlatView<'a> {
    pub values: &'a [i128],
    pub precision: u8,
    pub scale: i8,
    pub nulls: Option<&'a Bitmap>,
}

pub struct Decimal128Builder {
    values: MutableBuffer<i128>,
    precision: u8,
    scale: i8,
    nulls: MutableBitmap,
    has_nulls: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decimal128Range(pub i128, pub i128);

/// Runtime metadata for `Decimal128` (`precision`, `scale`) with a valid default `(38, 0)` so
/// `Decimal128Type::default_data_type()` and null downcasts never produce invalid `Decimal(0, 0)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalMeta {
    pub precision: u8,
    pub scale: i8,
}

impl DecimalMeta {
    pub const fn new(precision: u8, scale: i8) -> Self {
        Self { precision, scale }
    }
}

impl Default for DecimalMeta {
    fn default() -> Self {
        Self {
            precision: 38,
            scale: 0,
        }
    }
}

impl From<(u8, i8)> for DecimalMeta {
    fn from((precision, scale): (u8, i8)) -> Self {
        Self { precision, scale }
    }
}

impl ConcreteType for Decimal128Type {
    type Datum = Decimal128;
    type DatumRef<'a> = Decimal128;
    type FlatView<'a> = Decimal128FlatView<'a>;
    type Builder = Decimal128Builder;
    type DataRange = Decimal128Range;
    type Meta = DecimalMeta;

    fn data_type_with_meta(meta: DecimalMeta) -> DataType {
        DataType::Decimal(meta.precision, meta.scale)
    }

    fn meta_from_data_type(dt: &DataType) -> Option<DecimalMeta> {
        match dt {
            DataType::Decimal(p, s) => Some(DecimalMeta::new(*p, *s)),
            _ => None,
        }
    }
}

impl ConcreteDatum for Decimal128 {
    type Type = Decimal128Type;
    #[inline]
    fn as_ref(&self) -> Self {
        *self
    }
    fn downcast(v: ScalarValue) -> Option<Self> {
        match v {
            ScalarValue::Decimal128(x, _, _) => Some(Self(x)),
            _ => None,
        }
    }
    fn upcast(self, meta: DecimalMeta) -> ScalarValue {
        ScalarValue::Decimal128(self.0, meta.precision, meta.scale)
    }
}

impl<'a> ConcreteDatumRef<'a> for Decimal128 {
    type Type = Decimal128Type;
    #[inline]
    fn to_owned(&self) -> Self {
        *self
    }
    fn downcast(v: &'a ScalarValue) -> Option<Self> {
        match v {
            ScalarValue::Decimal128(x, _, _) => Some(Self(*x)),
            _ => None,
        }
    }
    fn upcast(&self, meta: DecimalMeta) -> ScalarValue {
        ScalarValue::Decimal128(self.0, meta.precision, meta.scale)
    }
}

impl<'a> ConcreteFlatView<'a> for Decimal128FlatView<'a> {
    type Type = Decimal128Type;
    #[inline]
    fn meta(self) -> DecimalMeta {
        DecimalMeta::new(self.precision, self.scale)
    }
    #[inline]
    fn len(self) -> usize {
        self.values.len()
    }
    #[inline]
    fn is_null(self, i: usize) -> bool {
        self.nulls.is_some_and(|n| !n.is_set(i))
    }
    #[inline]
    fn nulls(self) -> Option<&'a Bitmap> {
        self.nulls
    }
    #[inline]
    fn get(self, i: usize) -> Option<Decimal128> {
        if self.is_null(i) {
            None
        } else {
            Some(Decimal128(self.values[i]))
        }
    }
    fn borrow(v: &'a FlatVector) -> Option<Self> {
        match v {
            FlatVector::Decimal128 {
                values,
                precision,
                scale,
                nulls,
            } => Some(Self {
                values: values.as_slice(),
                precision: *precision,
                scale: *scale,
                nulls: nulls.as_ref(),
            }),
            _ => None,
        }
    }
}

impl ConcreteFlatVectorBuilder for Decimal128Builder {
    type Type = Decimal128Type;
    fn with_capacity_and_meta(capacity: usize, meta: DecimalMeta) -> Self {
        Self {
            values: MutableBuffer::with_capacity(capacity),
            precision: meta.precision,
            scale: meta.scale,
            nulls: MutableBitmap::with_capacity(capacity),
            has_nulls: false,
        }
    }
    #[inline]
    fn append_null(&mut self) {
        self.has_nulls = true;
        self.values.push(0);
        self.nulls.push(false);
    }
    #[inline]
    fn try_append(&mut self, v: Decimal128) -> exn::Result<(), crate::VectorError> {
        self.append(v);
        Ok(())
    }
    fn finish(self) -> FlatVector {
        FlatVector::Decimal128 {
            values: self.values.freeze(),
            precision: self.precision,
            scale: self.scale,
            nulls: self.has_nulls.then(|| self.nulls.freeze()),
        }
    }
}

impl InfallibleFlatVectorBuilder for Decimal128Builder {
    #[inline]
    fn append(&mut self, v: Decimal128) {
        self.values.push(v.0);
        self.nulls.push(true);
    }
}

impl ConcreteRange for Decimal128Range {
    type Type = Decimal128Type;
    fn downcast(v: DataRange) -> Option<(NullRange<Self>, DecimalMeta)> {
        match v {
            DataRange::Decimal128 {
                precision,
                scale,
                range,
            } => {
                let mapped = match range {
                    NullRange::AllNull => NullRange::AllNull,
                    NullRange::Range {
                        range: (lo, hi),
                        contains_null,
                    } => NullRange::new(Decimal128Range(lo, hi), contains_null),
                };
                Some((mapped, DecimalMeta { precision, scale }))
            }
            DataRange::Null => Some((NullRange::AllNull, DecimalMeta::default())),
            _ => None,
        }
    }
    fn upcast(v: NullRange<Self>, DecimalMeta { precision, scale }: DecimalMeta) -> DataRange {
        let range = match v {
            NullRange::AllNull => NullRange::AllNull,
            NullRange::Range {
                range,
                contains_null,
            } => NullRange::new((range.0, range.1), contains_null),
        };
        DataRange::Decimal128 {
            precision,
            scale,
            range,
        }
    }
    fn min(&self, DecimalMeta { precision, scale }: DecimalMeta) -> Option<ScalarValue> {
        Some(ScalarValue::Decimal128(self.0, precision, scale))
    }
    fn max(&self, DecimalMeta { precision, scale }: DecimalMeta) -> Option<ScalarValue> {
        Some(ScalarValue::Decimal128(self.1, precision, scale))
    }
}

// Slab-backed types borrow their scalar and vector values from the owning buffer.
macro_rules! impl_view_datum {
    ($kind:ident, $ty:ident, $owned:ty, $borrowed:ty, $borrow:ident) => {
        impl ConcreteDatum for $owned {
            type Type = $ty;
            #[inline]
            fn as_ref(&self) -> <$ty as ConcreteType>::DatumRef<'_> {
                self.$borrow()
            }
            fn downcast(value: ScalarValue) -> Option<Self> {
                match value {
                    ScalarValue::$kind(value) => Some(value),
                    _ => None,
                }
            }
            fn upcast(self, _meta: ()) -> ScalarValue {
                ScalarValue::$kind(self)
            }
        }

        impl<'a> ConcreteDatumRef<'a> for $borrowed {
            type Type = $ty;
            #[inline]
            fn to_owned(&self) -> $owned {
                (*self).to_owned()
            }
            fn downcast(value: &'a ScalarValue) -> Option<Self> {
                match value {
                    ScalarValue::$kind(value) => Some(value.$borrow()),
                    _ => None,
                }
            }
            fn upcast(&self, _meta: ()) -> ScalarValue {
                ScalarValue::$kind((*self).to_owned())
            }
        }
    };
}

macro_rules! impl_view_flat_view {
    ($kind:ident, $ty:ident, $flat:ident, $indices:ident, $storage:ident) => {
        impl<'a> ConcreteFlatView<'a> for $flat<'a> {
            type Type = $ty;
            #[inline]
            fn meta(self) {}
            #[inline]
            fn len(self) -> usize {
                self.$indices.len()
            }
            #[inline]
            fn is_null(self, i: usize) -> bool {
                self.nulls.is_some_and(|n| !n.is_set(i))
            }
            #[inline]
            fn nulls(self) -> Option<&'a Bitmap> {
                self.nulls
            }
            #[inline]
            fn get(self, i: usize) -> Option<<$ty as ConcreteType>::DatumRef<'a>> {
                (!self.is_null(i)).then(|| self.value(i))
            }
            fn borrow(value: &'a FlatVector) -> Option<Self> {
                match value {
                    FlatVector::$kind {
                        $indices,
                        $storage,
                        nulls,
                    } => Some(Self {
                        $indices: $indices.as_slice(),
                        $storage: $storage.as_slice(),
                        nulls: nulls.as_ref(),
                    }),
                    _ => None,
                }
            }
        }
    };
}

/// UTF-8 string concrete type backed by [`StringView`] slabs.
pub struct Utf8Type;

#[derive(Clone, Copy, Debug)]
pub struct Utf8FlatView<'a> {
    pub views: &'a [StringView],
    pub buffers: &'a [StringBuffer],
    pub nulls: Option<&'a Bitmap>,
}

pub struct Utf8Builder(StringViewBuilder);

impl_unit_meta_type!(
    Utf8Type,
    Utf8,
    String,
    &'a str,
    Utf8FlatView<'a>,
    Utf8Builder,
    (String, String)
);

impl_view_datum!(Utf8, Utf8Type, String, &'a str, as_str);
impl_view_flat_view!(Utf8, Utf8Type, Utf8FlatView, views, buffers);

impl<'a> Utf8FlatView<'a> {
    #[inline]
    fn value(self, i: usize) -> &'a str {
        self.views[i].as_str(self.buffers)
    }
}

impl ConcreteFlatVectorBuilder for Utf8Builder {
    type Type = Utf8Type;
    fn with_capacity_and_meta(capacity: usize, _meta: ()) -> Self {
        Self(StringViewBuilder::with_capacity(capacity))
    }
    #[inline]
    fn append_null(&mut self) {
        self.0.append_null();
    }
    fn try_append(&mut self, value: &str) -> exn::Result<(), crate::VectorError> {
        self.0.try_append_str(value)
    }
    fn finish(self) -> FlatVector {
        self.0.finish()
    }
}

impl InfallibleFlatVectorBuilder for Utf8Builder {
    #[inline]
    fn append(&mut self, v: &str) {
        self.0.append_str(v);
    }
}

impl_tuple_range!(Utf8Type, Utf8, String, |v| ScalarValue::Utf8(v.clone()));

/// Raw bytes concrete type backed by [`BinaryView`] slabs.
pub struct BinaryType;

#[derive(Clone, Copy, Debug)]
pub struct BinaryFlatView<'a> {
    pub views: &'a [BinaryView],
    pub buffers: &'a [StringBuffer],
    pub nulls: Option<&'a Bitmap>,
}

pub struct BinaryBuilder(BinaryViewBuilder);

impl_unit_meta_type!(
    BinaryType,
    Binary,
    Vec<u8>,
    &'a [u8],
    BinaryFlatView<'a>,
    BinaryBuilder,
    (Vec<u8>, Vec<u8>)
);

impl_view_datum!(Binary, BinaryType, Vec<u8>, &'a [u8], as_slice);
impl_view_flat_view!(Binary, BinaryType, BinaryFlatView, views, buffers);

impl<'a> BinaryFlatView<'a> {
    #[inline]
    fn value(self, i: usize) -> &'a [u8] {
        self.views[i].0.as_bytes(self.buffers)
    }
}

impl ConcreteFlatVectorBuilder for BinaryBuilder {
    type Type = BinaryType;
    fn with_capacity_and_meta(capacity: usize, _meta: ()) -> Self {
        Self(BinaryViewBuilder::with_capacity(capacity))
    }
    #[inline]
    fn append_null(&mut self) {
        self.0.append_null();
    }
    fn try_append(&mut self, value: &[u8]) -> exn::Result<(), crate::VectorError> {
        self.0.try_append(value)
    }
    fn finish(self) -> FlatVector {
        self.0.finish()
    }
}

impl InfallibleFlatVectorBuilder for BinaryBuilder {
    #[inline]
    fn append(&mut self, v: &[u8]) {
        self.0.try_append(v).expect("validated binary value");
    }
}

impl_tuple_range!(BinaryType, Binary, Vec<u8>, |v| ScalarValue::Binary(
    v.clone()
));

/// Semi-structured `Variant` concrete type backed by `FlatVector::Variant`.
pub struct VariantType;

#[derive(Clone, Copy, Debug)]
pub struct VariantFlatView<'a> {
    pub slices: &'a [VariantSlice],
    pub arena: &'a [u8],
    pub nulls: Option<&'a Bitmap>,
}

pub struct VariantBuilderAdapter(VariantVectorBuilder);

impl_unit_meta_type!(
    VariantType,
    Variant,
    VariantValue,
    VariantRef<'a>,
    VariantFlatView<'a>,
    VariantBuilderAdapter,
    (VariantValue, VariantValue)
);

impl_view_datum!(Variant, VariantType, VariantValue, VariantRef<'a>, as_ref);
impl_view_flat_view!(Variant, VariantType, VariantFlatView, slices, arena);

impl<'a> VariantFlatView<'a> {
    #[inline]
    fn value(self, i: usize) -> VariantRef<'a> {
        self.slices[i].as_variant(self.arena)
    }
}

impl ConcreteFlatVectorBuilder for VariantBuilderAdapter {
    type Type = VariantType;
    fn with_capacity_and_meta(capacity: usize, _meta: ()) -> Self {
        Self(VariantVectorBuilder::with_capacity(capacity))
    }
    #[inline]
    fn append_null(&mut self) {
        self.0.append_null();
    }
    fn try_append(&mut self, value: VariantRef<'_>) -> exn::Result<(), crate::VectorError> {
        self.0.try_append_variant(value)
    }
    fn finish(self) -> FlatVector {
        self.0.finish()
    }
    fn try_finish(self) -> exn::Result<FlatVector, crate::VectorError> {
        self.0.try_finish()
    }
}

impl_tuple_range!(
    VariantType,
    Variant,
    VariantValue,
    |v| ScalarValue::Variant(v.clone())
);

// ============================================================================
// Stable-Rust `macroweave` Type-Dispatch Macros (MSRV 1.98.0 compatible)
// ============================================================================

/// Generates a `match` arm block spliced across all 17 Goose concrete types.
///
/// Usage:
/// ```
/// use goose_vector::{match_all_types, ConcreteType, FlatVector};
///
/// fn describe_flat(flat: &FlatVector) -> &'static str {
///     match_all_types!(|Kind, ConcreteTy| {
///         match flat {
///             #(FlatVector::Kind { .. } => std::any::type_name::<ConcreteTy>(),)*
///         }
///     })
/// }
/// ```
#[macro_export]
macro_rules! match_all_types {
    (|$Kind:ident, $Type:ident| $($tt:tt)*) => {
        $crate::macroweave::splice!(
            ($Kind, $Type) in [
                (Boolean, $crate::concrete::BooleanType),
                (Int32, $crate::concrete::Int32Type),
                (Int8, $crate::concrete::Int8Type),
                (Int16, $crate::concrete::Int16Type),
                (UInt8, $crate::concrete::UInt8Type),
                (UInt16, $crate::concrete::UInt16Type),
                (UInt32, $crate::concrete::UInt32Type),
                (UInt64, $crate::concrete::UInt64Type),
                (Int64, $crate::concrete::Int64Type),
                (Float32, $crate::concrete::Float32Type),
                (Float64, $crate::concrete::Float64Type),
                (Decimal128, $crate::concrete::Decimal128Type),
                (Date32, $crate::concrete::Date32Type),
                (TimestampMicros, $crate::concrete::TimestampMicrosType),
                (Utf8, $crate::concrete::Utf8Type),
                (Binary, $crate::concrete::BinaryType),
                (Variant, $crate::concrete::VariantType),
            ] {
                $($tt)*
            }
        )
    };
}

/// Generates spliced match arms across the fixed-width non-decimal primitive types.
#[macro_export]
macro_rules! match_primitive_types {
    (|$Kind:ident, $Prim:ident| $($tt:tt)*) => {
        $crate::macroweave::splice!(
            ($Kind, $Prim) in [
                (Int32, i32),
                (Int8, i8),
                (Int16, i16),
                (UInt8, u8),
                (UInt16, u16),
                (UInt32, u32),
                (UInt64, u64),
                (Int64, i64),
                (Float32, f32),
                (Float64, f64),
                (Date32, i32),
                (TimestampMicros, i64),
            ] {
                $($tt)*
            }
        )
    };
}

/// Repeats a statement block for every Goose concrete type (`BooleanType` .. `VariantType`).
#[macro_export]
macro_rules! with_all_types {
    (|$T:ident| $stmt:tt) => {
        $crate::macroweave::repeat!(
            $T in [
                $crate::concrete::BooleanType,
                $crate::concrete::Int32Type,
                $crate::concrete::Int8Type,
                $crate::concrete::Int16Type,
                $crate::concrete::UInt8Type,
                $crate::concrete::UInt16Type,
                $crate::concrete::UInt32Type,
                $crate::concrete::UInt64Type,
                $crate::concrete::Int64Type,
                $crate::concrete::Float32Type,
                $crate::concrete::Float64Type,
                $crate::concrete::Decimal128Type,
                $crate::concrete::Date32Type,
                $crate::concrete::TimestampMicrosType,
                $crate::concrete::Utf8Type,
                $crate::concrete::BinaryType,
                $crate::concrete::VariantType,
            ] {
                $stmt;
            }
        );
    };
}

/// Repeats a statement block for the non-decimal numeric concrete types.
#[macro_export]
macro_rules! with_number_types {
    (|$T:ident| $stmt:tt) => {
        $crate::macroweave::repeat!(
            $T in [
                $crate::concrete::Int32Type,
                $crate::concrete::Int8Type,
                $crate::concrete::Int16Type,
                $crate::concrete::UInt8Type,
                $crate::concrete::UInt16Type,
                $crate::concrete::UInt32Type,
                $crate::concrete::UInt64Type,
                $crate::concrete::Int64Type,
                $crate::concrete::Float32Type,
                $crate::concrete::Float64Type,
            ] {
                $stmt;
            }
        );
    };
}

/// Repeats a statement block for integer concrete types.
#[macro_export]
macro_rules! with_int_types {
    (|$T:ident| $stmt:tt) => {
        $crate::macroweave::repeat!(
            $T in [
                $crate::concrete::Int32Type,
                $crate::concrete::Int8Type,
                $crate::concrete::Int16Type,
                $crate::concrete::UInt8Type,
                $crate::concrete::UInt16Type,
                $crate::concrete::UInt32Type,
                $crate::concrete::UInt64Type,
                $crate::concrete::Int64Type,
            ] {
                $stmt;
            }
        );
    };
}

/// Repeats a statement block for floating-point concrete types (`Float32Type`, `Float64Type`).
#[macro_export]
macro_rules! with_float_types {
    (|$T:ident| $stmt:tt) => {
        $crate::macroweave::repeat!(
            $T in [
                $crate::concrete::Float32Type,
                $crate::concrete::Float64Type,
            ] {
                $stmt;
            }
        );
    };
}
