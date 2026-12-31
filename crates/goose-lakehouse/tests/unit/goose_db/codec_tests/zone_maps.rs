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

mod tests {
    use std::io::Cursor;

    use goose_format::EncoderProfile;
    use goose_format::schema::FormatScalar;
    use goose_format::test_utils::CodecChoice;
    use goose_format::test_utils::EncodingChoice;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_lakehouse::test_utils::goose_db::codec::write_paged_column;
    use goose_vector::AlignedBuffer;
    use goose_vector::Vector;

    fn to_scalar(v: FormatScalar) -> ScalarValue {
        match v {
            FormatScalar::Boolean(b) => ScalarValue::Boolean(b),
            FormatScalar::Int8(n) => ScalarValue::Int8(n),
            FormatScalar::Int16(n) => ScalarValue::Int16(n),
            FormatScalar::Int32(n) => ScalarValue::Int32(n),
            FormatScalar::Int64(n) => ScalarValue::Int64(n),
            FormatScalar::UInt8(n) => ScalarValue::UInt8(n),
            FormatScalar::UInt16(n) => ScalarValue::UInt16(n),
            FormatScalar::UInt32(n) => ScalarValue::UInt32(n),
            FormatScalar::UInt64(n) => ScalarValue::UInt64(n),
            FormatScalar::Float32(f) => ScalarValue::Float32(f),
            FormatScalar::Float64(f) => ScalarValue::Float64(f),
            FormatScalar::Date32(d) => ScalarValue::Date32(d),
            FormatScalar::TimestampMicros(t) => ScalarValue::TimestampMicros(t),
            FormatScalar::Decimal128(v, p, s) => ScalarValue::Decimal128(v, p, s),
            FormatScalar::Utf8(s) => ScalarValue::Utf8(s),
            FormatScalar::Binary(b) => ScalarValue::Binary(b),
        }
    }

    fn bounds(vector: &Vector, encoding: EncodingChoice) -> Option<(ScalarValue, ScalarValue)> {
        let written = write_paged_column(
            &mut Cursor::new(Vec::new()),
            &Field::new("x", vector.data_type(), true),
            vector,
            encoding,
            CodecChoice::Auto,
            EncoderProfile::default(),
            2,
        )
        .unwrap();
        assert_eq!(written.min.is_some(), written.max.is_some());
        written.min.map(to_scalar).zip(written.max.map(to_scalar))
    }

    #[test]
    fn frame_bounds_cover_the_rows_of_every_encoding() {
        let binary = |v: &[u8]| ScalarValue::Binary(v.to_vec());
        let decimal = |v| ScalarValue::Decimal128(v, 38, 3);
        let cases: Vec<(Vec<ScalarValue>, usize, usize)> = vec![
            (vec![true.into(), false.into()], 1, 0),
            ([5i32, -9, 7].map(Into::into).to_vec(), 1, 2),
            ([5u64, u64::MAX, 7].map(Into::into).to_vec(), 0, 1),
            (
                [1.5f32, f32::NEG_INFINITY, 2.0].map(Into::into).to_vec(),
                1,
                2,
            ),
            ([1.5f64, f64::INFINITY, -2.0].map(Into::into).to_vec(), 2, 1),
            (
                ["b", "", "a value past the inline width"]
                    .map(Into::into)
                    .to_vec(),
                1,
                0,
            ),
            (
                vec![binary(b"\xff"), binary(b"a value past the inline width")],
                1,
                0,
            ),
            (
                vec![decimal(3), decimal(-(1 << 100)), decimal(1 << 100)],
                1,
                2,
            ),
            ([3, i32::MIN, 9].map(ScalarValue::Date32).to_vec(), 1, 2),
            ([3, -4, 9].map(ScalarValue::TimestampMicros).to_vec(), 1, 2),
        ];
        for (values, min, max) in cases {
            let dt = values[0].data_type();
            let expected = Some((values[min].clone(), values[max].clone()));
            let mut rows = values.clone();
            rows.push(ScalarValue::Null(dt.clone()));
            let flat = Vector::from_scalars(&dt, &rows).unwrap();
            assert_eq!(bounds(&flat, EncodingChoice::Plain), expected, "{dt}");

            let codes: Vec<u32> = (0..rows.len() as u32).rev().chain([0, 0]).collect();
            let codes = AlignedBuffer::from_slice(&codes);
            let dictionary = Vector::from_dictionary(codes, flat, None).unwrap();
            assert_eq!(bounds(&dictionary, EncodingChoice::Plain), expected, "{dt}");

            let constant = Vector::new_constant(values[0].clone(), 5);
            let only = Some((values[0].clone(), values[0].clone()));
            assert_eq!(bounds(&constant, EncodingChoice::Plain), only, "{dt}");
            let nulls = Vector::new_null(dt.clone(), 5);
            assert_eq!(bounds(&nulls, EncodingChoice::Plain), None, "{dt}");
        }
    }

    #[test]
    fn plain_bounds_are_absent_when_a_row_is_nan() {
        for nan in [
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float64(-f64::NAN),
        ] {
            let dt = nan.data_type();
            let one = ScalarValue::Int32(1).cast_to(&dt).unwrap();
            for rows in [
                vec![one.clone(), nan.clone()],
                vec![nan.clone(), one],
                vec![nan],
            ] {
                let vector = Vector::from_scalars(&dt, &rows).unwrap();
                assert_eq!(bounds(&vector, EncodingChoice::Plain), None, "{rows:?}");
            }
        }
    }

    #[test]
    fn timestamps_outside_i64_nanosecond_range_preserve_i128_bounds() {
        let limit = i64::MAX / 1000;
        let timestamps = |values: &[i64]| {
            let values: Vec<_> = values
                .iter()
                .map(|&v| ScalarValue::TimestampMicros(v))
                .collect();
            Vector::from_scalars(&DataType::TimestampMicros, &values).unwrap()
        };
        let inside = Some((
            ScalarValue::TimestampMicros(-limit),
            ScalarValue::TimestampMicros(limit),
        ));
        assert_eq!(
            bounds(&timestamps(&[0, limit, -limit]), EncodingChoice::Auto),
            inside
        );
        for outside in [limit + 1, -limit - 2, i64::MIN, i64::MAX] {
            for rows in [&[0, outside, 1][..], &[outside]] {
                let vector = timestamps(rows);
                let lo = *rows.iter().min().unwrap();
                let hi = *rows.iter().max().unwrap();
                assert_eq!(
                    bounds(&vector, EncodingChoice::Auto),
                    Some((
                        ScalarValue::TimestampMicros(lo),
                        ScalarValue::TimestampMicros(hi)
                    )),
                    "{rows:?}"
                );
            }
        }
        let entries = timestamps(&[0, i64::MAX]);
        let codes = |codes: &[u32]| AlignedBuffer::from_slice(codes);
        let unused = Vector::from_dictionary(codes(&[0, 0]), entries.clone(), None).unwrap();
        assert_eq!(
            bounds(&unused, EncodingChoice::Auto),
            Some((
                ScalarValue::TimestampMicros(0),
                ScalarValue::TimestampMicros(0)
            ))
        );
        let used = Vector::from_dictionary(codes(&[0, 1]), entries, None).unwrap();
        assert_eq!(
            bounds(&used, EncodingChoice::Auto),
            Some((
                ScalarValue::TimestampMicros(0),
                ScalarValue::TimestampMicros(i64::MAX)
            ))
        );
    }
}
