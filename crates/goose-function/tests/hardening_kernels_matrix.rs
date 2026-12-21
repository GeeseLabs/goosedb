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

use goose_function::FuncRegistry;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::Decimal128;
use goose_ir::ScalarValue::Float64;
use goose_ir::ScalarValue::Int64;
use goose_ir::ScalarValue::TimestampMicros;
use goose_ir::ScalarValue::Utf8;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

fn check(
    live: ScalarValue,
    hidden: ScalarValue,
    expected: ScalarValue,
    eval: impl Fn(&Vector, &SelectivityVector) -> Vector,
) {
    // Cross the bitmap word boundary. Code 1 is either masked out or outer NULL.
    let codes: [u32; 67] = std::array::from_fn(|i| [0, 1, 1, 2][i % 4]);
    let valid: [bool; 67] = std::array::from_fn(|i| i % 4 != 2);
    let len = codes.len();
    let entries = [live.clone(), hidden, ScalarValue::Null(live.data_type())];
    let dict = Vector::Dictionary(DictionaryVector {
        values: Vector::from_scalars(&live.data_type(), &entries)
            .unwrap()
            .to_flat()
            .into(),
        indices: AlignedBuffer::from_slice(&codes),
        nulls: Some(Bitmap::from_bools(&valid)),
    });
    let flat = Vector::Flat(dict.to_flat());
    let constant = Vector::new_constant(live, len);
    for stride in [1, 8] {
        let selected: Vec<_> = (0..len).map(|i| i % 4 != 1 && i % stride == 0).collect();
        let mask = SelectivityVector::from_bitmap(Bitmap::from_bools(&selected));
        for input in [&flat, &dict, &constant] {
            let result = eval(input, &mask);
            assert_eq!(result.data_type(), expected.data_type());
            for (row, active) in selected.iter().enumerate() {
                if *active && (codes[row] == 0 || matches!(input, Vector::Constant(_))) {
                    assert_eq!(
                        Expr::Literal(result.get_scalar(row)),
                        Expr::Literal(expected.clone()),
                        "row {row}"
                    );
                } else {
                    assert!(result.is_null(row), "row {row}");
                }
            }
        }
    }
}

#[test]
fn division_skips_zero_and_overflow_in_dead_lanes() {
    for hidden in [0, -1] {
        check(Int64(1), Int64(hidden), Int64(i64::MIN), |divisor, mask| {
            let lhs = Vector::new_constant(Int64(i64::MIN), divisor.len());
            FuncRegistry::get()
                .eval_binary(
                    BinaryOp::IntDiv,
                    &lhs,
                    divisor,
                    Some(mask),
                    &DataType::Int64,
                )
                .unwrap()
        });
    }
}

#[test]
fn precision_unicode_and_timestamp_intervals() {
    let large = Float64(9_007_199_254_740_991.0);
    for (func, live, hidden, rest, expected) in [
        (
            ScalarFunc::Round,
            large.clone(),
            Float64(1.25),
            vec![Int64(1)],
            large,
        ),
        (
            ScalarFunc::Round,
            Float64(-0.0),
            Float64(1.0),
            vec![Int64(2)],
            Float64(-0.0),
        ),
        (
            ScalarFunc::Round,
            Decimal128(145, 3, 1),
            Decimal128(999, 3, 1),
            vec![Int64(0)],
            Decimal128(150, 3, 1),
        ),
        (
            ScalarFunc::WidthBucket,
            Float64(29.0),
            Float64(71.0),
            vec![Float64(0.0), Float64(100.0), Int64(100)],
            Int64(30),
        ),
        (
            ScalarFunc::Upper,
            Utf8("straße界".into()),
            Utf8("ß".into()),
            vec![],
            Utf8("STRASSE界".into()),
        ),
    ] {
        check(live, hidden, expected.clone(), |input, mask| {
            let args: Vec<_> = rest
                .iter()
                .map(|v| Vector::new_constant(v.clone(), input.len()))
                .collect();
            let args: Vec<_> = std::iter::once(input).chain(&args).collect();
            FuncRegistry::get()
                .eval_scalar(func, &args, Some(mask), &expected.data_type(), input.len())
                .unwrap()
        });
    }
    check(
        TimestampMicros(-1),
        TimestampMicros(i64::MAX),
        TimestampMicros(0),
        |input, mask| {
            let unit = Vector::new_constant(Utf8("microsecond".into()), input.len());
            let count = Vector::new_constant(Int64(1), input.len());
            FuncRegistry::get()
                .eval_scalar(
                    ScalarFunc::DateAdd,
                    &[&unit, &count, input],
                    Some(mask),
                    &DataType::TimestampMicros,
                    input.len(),
                )
                .unwrap()
        },
    );
}
