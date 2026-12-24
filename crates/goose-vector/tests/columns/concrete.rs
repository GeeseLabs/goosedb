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

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::VariantRef;
use goose_ir::VariantValue;
use goose_vector::concrete::*;
use goose_vector::*;

#[test]
fn primitive_builders_keep_boundaries_validity_and_float_bits() {
    let mut builder = PrimBuilder::<Int8Type, i8>::with_capacity(3);
    builder.append(Int8(i8::MIN));
    builder.append_null();
    builder.append(Int8(i8::MAX));
    let flat = builder.finish();
    assert_eq!(flat.len(), 3);
    let view = flat.view::<Int8Type>().unwrap();
    assert_eq!(view.as_slice(), &[i8::MIN, 0, i8::MAX]);
    assert_eq!(view.get(0), Some(Int8(i8::MIN)));
    assert_eq!(view.get(1), None);
    assert!(view.is_null(1) && !view.is_null(2));
    assert!(view.nulls().is_some());

    let vector = Vector::Flat(flat);
    assert_eq!(vector.data_type(), DataType::Int8);
    assert!(vector.view::<UInt8Type>().is_none());
    assert!(vector.view::<Int16Type>().is_none());
    let typed = vector.view::<Int8Type>().unwrap();
    assert!(typed.may_have_nulls());
    assert_eq!(
        typed.iter().collect::<Vec<_>>(),
        [Some(Int8(i8::MIN)), None, Some(Int8(i8::MAX))]
    );

    // A builder that never sees a null emits no validity bitmap.
    let mut builder = PrimBuilder::<UInt64Type, u64>::with_capacity(2);
    builder.append(UInt64(0));
    builder.append(UInt64(u64::MAX));
    let flat = builder.finish();
    assert!(flat.nulls().is_none());
    assert_eq!(
        flat.view::<UInt64Type>().unwrap().get(1),
        Some(UInt64(u64::MAX))
    );
    assert_eq!(
        Vector::Flat(flat).get_scalar(1),
        ScalarValue::UInt64(u64::MAX)
    );

    // The vector layer stores float bits verbatim; only range elements canonicalize.
    let mut builder = PrimBuilder::<Float64Type, f64>::with_capacity(3);
    for v in [-0.0, f64::NAN, f64::INFINITY] {
        builder.append(Float64(v));
    }
    let flat = builder.finish();
    let fv = flat.view::<Float64Type>().unwrap();
    assert_eq!(fv.get(0).unwrap().0.to_bits(), (-0.0f64).to_bits());
    assert!(fv.get(1).unwrap().0.is_nan());
    assert_eq!(Float64(-0.0).to_range_elem(), OrderedF64(0.0));
    assert_eq!(Float64(f64::NAN).to_range_elem(), OrderedF64(-f64::NAN));
    assert!(Float64(f64::NAN).to_range_elem() > OrderedF64(f64::INFINITY));
    assert!(Float64(f64::NEG_INFINITY).to_range_elem() < OrderedF64(f64::MIN));
    assert_eq!(Float32(-0.0).to_range_elem(), OrderedF32(0.0));
    assert!(Float32(f32::NAN).to_range_elem() > OrderedF32(f32::INFINITY));

    let mut builder = BooleanBuilder::with_capacity(3);
    builder.append_option(Some(true));
    builder.append_option(None);
    builder.append_option(Some(false));
    let flat = builder.finish();
    let bv = flat.view::<BooleanType>().unwrap();
    assert_eq!(
        [bv.get(0), bv.get(1), bv.get(2)],
        [Some(true), None, Some(false)]
    );
    let mut builder = BooleanBuilder::with_capacity(1);
    builder.append(false);
    assert!(builder.finish().nulls().is_none());
}

#[test]
fn decimal_vectors_carry_precision_and_scale_through_every_encoding() {
    let max = 10i128.pow(38) - 1;
    let mut builder = Decimal128Builder::with_capacity_and_meta(2, DecimalMeta::new(38, 38));
    builder.append(Decimal128(max));
    builder.append(Decimal128(-max));
    let flat = builder.finish();
    assert_eq!(
        flat.view::<Decimal128Type>().unwrap().meta(),
        DecimalMeta::new(38, 38)
    );
    assert!(flat.nulls().is_none());
    let vector = Vector::Flat(flat);
    assert_eq!(vector.data_type(), DataType::Decimal(38, 38));
    assert_eq!(vector.get_scalar(1), ScalarValue::Decimal128(-max, 38, 38));
    let typed = vector.view::<Decimal128Type>().unwrap();
    assert_eq!(typed.data_type(), DataType::Decimal(38, 38));

    let constant_vec = Vector::new_constant(ScalarValue::Decimal128(-5, 3, 2), 2);
    let constant = constant_vec.view::<Decimal128Type>().unwrap();
    assert_eq!(constant.meta(), DecimalMeta::new(3, 2));
    assert_eq!(constant.get(1), Some(Decimal128(-5)));

    // A typed NULL keeps its declared metadata; an untyped NULL takes the valid default.
    let typed_null_vec = Vector::new_null(DataType::Decimal(5, 2), 2);
    let typed_null = typed_null_vec.view::<Decimal128Type>().unwrap();
    assert_eq!(typed_null.meta(), DecimalMeta::new(5, 2));
    assert!(typed_null.is_null(1) && typed_null.may_have_nulls());
    assert_eq!(typed_null.get(0), None);
    let untyped_vec = Vector::new_null(DataType::Null, 2);
    let untyped = untyped_vec.view::<Decimal128Type>().unwrap();
    assert_eq!(untyped.data_type(), DataType::Decimal(38, 0));
    assert_eq!(
        Decimal128Type::default_data_type(),
        DataType::Decimal(38, 0)
    );
}

#[test]
fn constant_and_dictionary_views_respect_logical_types_and_nulls() {
    let constant = Vector::new_constant(ScalarValue::Int16(i16::MIN), 3);
    let typed = constant.view::<Int16Type>().unwrap();
    assert!(matches!(
        typed,
        VectorView::Const {
            value: Some(Int16(i16::MIN)),
            len: 3,
            ..
        }
    ));
    assert_eq!(typed.get(2), Some(Int16(i16::MIN)));
    assert!(!typed.may_have_nulls());
    // Physically identical integer and temporal payloads are distinct logical types.
    let int = Vector::new_constant(ScalarValue::Int32(1), 1);
    assert!(int.view::<Int16Type>().is_none());
    assert!(int.view::<Date32Type>().is_none());
    let ts = Vector::new_constant(ScalarValue::TimestampMicros(i64::MIN), 1);
    assert!(ts.view::<Int64Type>().is_none());
    assert_eq!(
        ts.view::<TimestampMicrosType>().unwrap().get(0),
        Some(TimestampMicros(i64::MIN))
    );

    let values = Vector::from_scalars(
        &DataType::Utf8,
        &["x".into(), ScalarValue::Null(DataType::Utf8)],
    )
    .unwrap()
    .to_flat();
    let dictionary = Vector::Dictionary(goose_vector::vector::DictionaryVector {
        indices: goose_vector::buffer::AlignedBuffer::from_slice(&[0, 1, 0, 0]),
        values: std::sync::Arc::new(values),
        nulls: Some(Bitmap::from_bools(&[true, true, false, true])),
    });
    let typed = dictionary.view::<Utf8Type>().unwrap();
    assert_eq!(typed.len(), 4);
    assert!(typed.may_have_nulls());
    assert_eq!(
        typed.iter().collect::<Vec<_>>(),
        [Some("x"), None, None, Some("x")]
    );
    assert_eq!(
        typed.iter().rev().map(|v| v.is_some()).collect::<Vec<_>>(),
        [true, false, false, true]
    );
}

#[test]
fn view_builders_distinguish_empty_values_from_nulls() {
    let long = "a string longer than the inline view prefix";
    let mut builder = Utf8Builder::with_capacity(4);
    builder.append("");
    builder.append_null();
    builder.append(long);
    builder.append("\u{e9}\u{6c34}");
    let flat = builder.finish();
    assert_eq!(flat.len(), 4);
    let uv = flat.view::<Utf8Type>().unwrap();
    assert_eq!(
        (0..4).map(|i| uv.get(i)).collect::<Vec<_>>(),
        [Some(""), None, Some(long), Some("\u{e9}\u{6c34}")]
    );
    let vector = Vector::Flat(flat);
    assert!(vector.view::<BinaryType>().is_none());
    assert_eq!(vector.view::<Utf8Type>().unwrap().get(2), Some(long));

    let blob = [0xaa_u8; 40];
    let mut builder = BinaryBuilder::with_capacity(4);
    builder.append(&[]);
    builder.append_null();
    builder.append(&[0x00, 0xff]);
    builder.try_append(&blob).unwrap();
    let flat = builder.finish();
    let bv = flat.view::<BinaryType>().unwrap();
    assert_eq!(bv.get(0), Some(&[][..]));
    assert!(bv.is_null(1));
    assert_eq!(bv.get(2), Some(&[0x00, 0xff][..]));
    assert_eq!(bv.get(3), Some(&blob[..]));

    let one = VariantValue::uint(1);
    let text = VariantValue::string("").unwrap();
    let mut builder = VariantBuilderAdapter::with_capacity(3);
    builder.try_append(one.as_ref()).unwrap();
    builder.append_null();
    builder.try_append(text.as_ref()).unwrap();
    let flat = builder.try_finish().unwrap();
    let vv = flat.view::<VariantType>().unwrap();
    assert!(matches!(vv.get(0), Some(VariantRef::UInt(1))));
    assert!(vv.is_null(1));
    assert!(matches!(vv.get(2), Some(VariantRef::String(""))));
    // A Variant JSON null is a value, not a SQL NULL.
    let mut builder = VariantBuilderAdapter::with_capacity(1);
    builder
        .try_append(VariantValue::json_null().as_ref())
        .unwrap();
    let flat = builder.try_finish().unwrap();
    assert!(!flat.is_null(0));
    assert!(matches!(
        flat.view::<VariantType>().unwrap().get(0),
        Some(VariantRef::JsonNull)
    ));
}

#[test]
fn data_ranges_round_trip_bounds_and_reject_mismatched_types() {
    let nan = DataRange::from_scalar(&ScalarValue::Float64(f64::NAN));
    let (lo, hi, contains_null) = nan.to_min_max();
    assert!(matches!(lo, Some(ScalarValue::Float64(v)) if v.is_nan()));
    assert!(matches!(hi, Some(ScalarValue::Float64(v)) if v.is_nan()));
    assert!(!contains_null);

    let null = DataRange::from_scalar(&ScalarValue::Null(DataType::Int8));
    assert_eq!(null, DataRange::Int8(NullRange::AllNull));
    assert!(null.contains_null());
    assert_eq!(null.to_min_max(), (None, None, true));

    let extreme = DataRange::from_scalar(&ScalarValue::UInt64(u64::MAX));
    assert_eq!(
        extreme.to_min_max(),
        (
            Some(ScalarValue::UInt64(u64::MAX)),
            Some(ScalarValue::UInt64(u64::MAX)),
            false
        )
    );

    let small = ScalarValue::Int16;
    assert!(
        DataRange::from_min_max(&DataType::Int8, Some(&small(1)), Some(&small(2)), false).is_none()
    );
    assert!(DataRange::from_min_max(&DataType::Int16, None, Some(&small(2)), false).is_none());
    assert!(
        DataRange::from_min_max(
            &DataType::Int32,
            Some(&ScalarValue::Date32(1)),
            Some(&ScalarValue::Date32(2)),
            false
        )
        .is_none()
    );
    let decimal = DataType::Decimal(10, 2);
    assert!(
        DataRange::from_min_max(
            &decimal,
            Some(&ScalarValue::Decimal128(1, 10, 2)),
            Some(&ScalarValue::Decimal128(2, 10, 3)),
            false
        )
        .is_none()
    );

    let lo = ScalarValue::Decimal128(-5, 10, 2);
    let hi = ScalarValue::Decimal128(7, 10, 2);
    let range = DataRange::from_min_max(&decimal, Some(&lo), Some(&hi), true).unwrap();
    assert_eq!(range.data_type(), decimal);
    assert_eq!(range.to_min_max(), (Some(lo), Some(hi), true));
    assert_eq!(
        range.downcast::<Decimal128Type>(),
        Some((
            NullRange::new(Decimal128Range(-5, 7), true),
            DecimalMeta::new(10, 2)
        ))
    );

    // Date and integer ranges are disjoint even though both store `i32`.
    let ints = DataRange::Int32(NullRange::non_null((1, 2)));
    assert!(!ints.is_always_false_or_null());
    assert!(ints.clone().downcast::<Date32Type>().is_none());
    assert_eq!(
        ints.downcast::<Int32Type>(),
        Some((NullRange::non_null((1, 2)), ()))
    );
    let dates = DataRange::Date32(NullRange::non_null((-719_162, 2_932_896)));
    assert_eq!(
        dates.downcast::<Date32Type>(),
        Some((NullRange::non_null(Date32Range(-719_162, 2_932_896)), ()))
    );
    assert_eq!(
        DataRange::Null.downcast::<TimestampMicrosType>(),
        Some((NullRange::AllNull, ()))
    );
    assert_eq!(
        DataRange::Null.downcast::<Decimal128Type>(),
        Some((NullRange::AllNull, DecimalMeta::default()))
    );

    let boolean = |lo, hi| DataRange::Boolean(NullRange::new((lo, hi), true));
    assert!(boolean(false, false).is_always_false_or_null());
    assert!(!boolean(false, true).is_always_false_or_null());
    assert!(DataRange::Boolean(NullRange::AllNull).is_always_false_or_null());
    assert!(DataRange::Null.is_always_false_or_null());
}
