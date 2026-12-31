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
    use goose_format::test_utils::PforPage;
    use goose_format::test_utils::fastlanes_packed_len;
    use goose_format::test_utils::low_bits_mask;
    use goose_function::predicate::EarlyPredicate;
    use goose_function::predicate::eval_early_predicates;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::ScalarValue;
    use goose_lakehouse::test_utils::goose_db::codec::IntKind;
    use goose_lakehouse::test_utils::goose_db::codec::decode_pfor_selected;
    use goose_lakehouse::test_utils::goose_db::codec::decode_pfor_to_vector;
    use goose_lakehouse::test_utils::goose_db::codec::encode_null_header;
    use goose_lakehouse::test_utils::goose_db::codec::encode_pfor_body;
    use goose_lakehouse::test_utils::goose_db::codec::eval_pfor_predicates;
    use goose_lakehouse::test_utils::goose_db::codec::pfor_supports_predicate;
    use goose_lakehouse::test_utils::goose_db::codec::vector_from_int_kind_i64;
    use goose_vector::Bitmap;
    use goose_vector::MutableBitmap;
    use goose_vector::SelectivityVector;
    use goose_vector::Vector;

    const ROW_COUNTS: [usize; 11] = [0, 1, 15, 16, 63, 64, 1023, 1024, 1025, 4096, 5000];

    fn body(vals: &[i64], nulls: Option<&Bitmap>) -> Vec<u8> {
        let mut out = Vec::new();
        encode_pfor_body(vals, nulls, 0, &mut out);
        out
    }

    fn xorshift(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    /// 4,090 values in `0..100` and 6 outliers at `i64::MAX / 2`.
    fn outlier_page() -> Vec<i64> {
        (0..4096i64)
            .map(|i| {
                if i % 683 == 5 {
                    i64::MAX / 2
                } else {
                    i * 37 % 100
                }
            })
            .collect()
    }

    /// Values spanning `width` bits above `base`, with a few wide outliers.
    fn values(n: usize, width: u8, base: i64, seed: u64) -> Vec<i64> {
        let mut state = seed | 1;
        let mask = low_bits_mask(width);
        (0..n)
            .map(|i| {
                let d = if i % 211 == 7 {
                    mask
                } else {
                    xorshift(&mut state) & (mask >> 3)
                };
                (base as u64).wrapping_add(d) as i64
            })
            .collect()
    }

    fn every_third_null(n: usize) -> Bitmap {
        let mut bits = MutableBitmap::with_capacity(n);
        for i in 0..n {
            bits.push(i % 3 != 1);
        }
        bits.freeze()
    }

    fn scalars(vec: &Vector) -> Vec<ScalarValue> {
        (0..vec.len()).map(|i| vec.get_scalar(i)).collect()
    }

    fn expected(vals: &[i64], nulls: Option<&Bitmap>) -> Vec<ScalarValue> {
        vals.iter()
            .enumerate()
            .map(|(i, &v)| {
                if nulls.is_none_or(|b| b.is_set(i)) {
                    ScalarValue::Int64(v)
                } else {
                    ScalarValue::Null(DataType::Int64)
                }
            })
            .collect()
    }

    #[test]
    fn outliers_become_patches_and_shrink_the_page() {
        let vals = outlier_page();
        let bytes = body(&vals, None);
        PforPage::parse(&bytes, vals.len()).unwrap();
        assert_eq!(bytes[8], 7);
        assert_eq!(u16::from_le_bytes([bytes[9], bytes[10]]), 6);
        // Plain frame of reference needs 62 bits per row for the same page.
        let for_bytes = 9 + (4096 * 62usize).div_ceil(8);
        assert!(
            for_bytes > 4 * bytes.len(),
            "{for_bytes} vs {}",
            bytes.len()
        );
        let vec = decode_pfor_to_vector(&bytes, vals.len(), IntKind::Int64, None).unwrap();
        assert_eq!(scalars(&vec), expected(&vals, None));
    }

    #[test]
    fn exception_free_pages_cost_two_bytes_over_frame_of_reference() {
        let vals: Vec<i64> = (0..3000).map(|i| 1_000 + i % 512).collect();
        let bytes = body(&vals, None);
        assert_eq!(bytes.len(), 9 + 2 + (3000 * 9usize).div_ceil(8));
        assert_eq!(&bytes[9..11], &[0, 0]);
    }

    #[test]
    fn round_trips_every_width_length_and_nullability() {
        for width in [0u8, 1, 7, 31, 62, 64] {
            for n in ROW_COUNTS {
                let base = if width == 64 { i64::MIN } else { -1_000 };
                let vals = values(n, width, base, u64::from(width) + n as u64);
                let validity = every_third_null(n);
                for nulls in [None, Some(&validity)] {
                    let bytes = body(&vals, nulls);
                    let vec =
                        decode_pfor_to_vector(&bytes, n, IntKind::Int64, nulls.cloned()).unwrap();
                    assert_eq!(scalars(&vec), expected(&vals, nulls), "w {width} n {n}");
                    let rows: Vec<u32> = (0..n as u32).filter(|r| r % 5 != 3).collect();
                    let sel = decode_pfor_selected(
                        &bytes,
                        n,
                        &rows,
                        IntKind::Int64,
                        nulls.map(|b| b.take(&rows)),
                    )
                    .unwrap();
                    let want: Vec<ScalarValue> = rows
                        .iter()
                        .map(|&r| expected(&vals, nulls)[r as usize].clone())
                        .collect();
                    assert_eq!(scalars(&sel), want, "w {width} n {n}");
                }
            }
        }
    }

    #[test]
    fn decodes_into_every_int_like_kind() {
        let n = 2_500;
        let cases: [(IntKind, i64, i64); 10] = [
            (IntKind::Int8, -128, 127),
            (IntKind::Int16, -30_000, 30_000),
            (IntKind::Int32, i64::from(i32::MIN), i64::from(i32::MAX)),
            (IntKind::Int64, i64::MIN, i64::MAX),
            (IntKind::UInt8, 0, 255),
            (IntKind::UInt16, 0, 65_535),
            (IntKind::UInt32, 0, i64::from(u32::MAX)),
            (IntKind::Date32, -719_162, 2_932_896),
            (IntKind::TimestampMicros, -9_000_000_000, 9_000_000_000_000),
            (
                IntKind::NarrowDecimal {
                    precision: 18,
                    scale: 2,
                },
                -999_999_999,
                999_999_999_999,
            ),
        ];
        let mut state = 99u64;
        for (kind, lo, hi) in cases {
            let span = (hi as i128 - lo as i128) as u128;
            let mut vals: Vec<i64> = (0..n)
                .map(|i| match i % 400 {
                    0 => hi,
                    1 => lo,
                    _ => {
                        (lo as i128 + (u128::from(xorshift(&mut state)) % (span / 50 + 1)) as i128)
                            as i64
                    }
                })
                .collect();
            if matches!(kind, IntKind::TimestampMicros) {
                // Timestamps are stored as nanoseconds.
                vals.iter_mut().for_each(|v| *v *= 1_000);
            }
            let validity = every_third_null(n);
            let bytes = body(&vals, Some(&validity));
            let got = decode_pfor_to_vector(&bytes, n, kind, Some(validity.clone())).unwrap();
            let want = vector_from_int_kind_i64(kind, &vals, Some(validity.clone()));
            assert_eq!(scalars(&got), scalars(&want), "{kind:?}");
        }
    }

    fn reference_selection(
        vec: &Vector,
        preds: &[EarlyPredicate],
        initial: Option<&SelectivityVector>,
    ) -> Vec<u32> {
        eval_early_predicates(preds, vec, initial)
            .unwrap()
            .to_indices()
    }

    #[test]
    fn compressed_domain_predicates_match_decoded_evaluation() {
        let n = 4_100;
        let mut vals = outlier_page();
        vals.extend([-3, 250, 99, 4]);
        let validity = every_third_null(n);
        let mut active = MutableBitmap::with_capacity(n);
        for i in 0..n {
            active.push(i % 7 != 0);
        }
        let active = SelectivityVector::from_bitmap(active.freeze());
        let lit = ScalarValue::Int64;
        let mut preds: Vec<Vec<EarlyPredicate>> = Vec::new();
        for op in [
            BinaryOp::Eq,
            BinaryOp::NotEq,
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Gt,
            BinaryOp::GtEq,
        ] {
            for v in [i64::MIN, -3, 0, 42, 99, 100, i64::MAX / 2, i64::MAX] {
                preds.push(vec![EarlyPredicate::Cmp { op, lit: lit(v) }]);
            }
        }
        preds.push(vec![EarlyPredicate::InSet(vec![
            lit(4),
            lit(i64::MAX / 2),
            lit(-9),
        ])]);
        preds.push(vec![EarlyPredicate::Between {
            low: lit(10),
            high: lit(20),
        }]);
        preds.push(vec![
            EarlyPredicate::IsNotNull,
            EarlyPredicate::Cmp {
                op: BinaryOp::Gt,
                lit: lit(50),
            },
        ]);
        preds.push(vec![EarlyPredicate::IsNull]);
        for nulls in [None, Some(&validity)] {
            let bytes = body(&vals, nulls);
            let vec = decode_pfor_to_vector(&bytes, n, IntKind::Int64, nulls.cloned()).unwrap();
            for pred in &preds {
                for initial in [None, Some(&active)] {
                    for need in [false, true] {
                        let (sel, out) = eval_pfor_predicates(
                            &bytes,
                            n,
                            IntKind::Int64,
                            nulls.cloned(),
                            pred,
                            initial,
                            need,
                        )
                        .unwrap();
                        let want = reference_selection(&vec, pred, initial);
                        assert_eq!(sel.to_indices(), want, "{pred:?}");
                        assert_eq!(out.is_some(), need && !want.is_empty(), "{pred:?}");
                    }
                }
            }
        }
    }

    #[test]
    fn decimal_predicates_require_the_column_scale() {
        let kind = IntKind::NarrowDecimal {
            precision: 12,
            scale: 2,
        };
        let cmp = |lit| EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit,
        };
        assert!(pfor_supports_predicate(
            kind,
            &cmp(ScalarValue::Decimal128(5, 18, 2))
        ));
        assert!(!pfor_supports_predicate(
            kind,
            &cmp(ScalarValue::Decimal128(5, 12, 3))
        ));
        assert!(!pfor_supports_predicate(
            IntKind::TimestampMicros,
            &cmp(ScalarValue::TimestampMicros(5))
        ));
        assert!(!pfor_supports_predicate(kind, &EarlyPredicate::IsNull));
    }

    #[test]
    fn corrupt_and_truncated_bodies_fail_without_panicking() {
        let n = 1_500;
        let mut vals = values(n, 20, 3, 17);
        vals[10] = i64::MAX / 3;
        vals[900] = i64::MAX / 5;
        let validity = every_third_null(n);
        let bytes = body(&vals, Some(&validity));
        assert!(u16::from_le_bytes([bytes[9], bytes[10]]) > 0);
        for cut in 0..bytes.len() {
            assert!(PforPage::parse(&bytes[..cut], n).is_err(), "cut {cut}");
        }
        let rows: Vec<u32> = (0..n as u32).step_by(3).collect();
        let preds = [EarlyPredicate::Cmp {
            op: BinaryOp::Gt,
            lit: ScalarValue::Int64(1_000),
        }];
        let mut raw = Vec::new();
        encode_null_header(n, Some(&validity), 0, &mut raw);
        let header = raw.len();
        raw.extend_from_slice(&bytes);
        for at in 0..raw.len() {
            for bit in [0u8, 3, 7] {
                let mut bad = raw.clone();
                bad[at] ^= 1 << bit;
                let body = &bad[header..];
                // Each call must return, with an error or with some values.
                let _ = decode_pfor_to_vector(body, n, IntKind::Int32, None);
                let _ = decode_pfor_selected(body, n, &rows, IntKind::Int16, None);
                let _ = eval_pfor_predicates(body, n, IntKind::Int64, None, &preds, None, true);
            }
        }
        let mut bad_rows = bytes.clone();
        let rows_at = 11 + fastlanes_packed_len(n, bytes[8]).unwrap() + 1;
        bad_rows[rows_at..rows_at + 4].copy_from_slice(&[9, 0, 9, 0]);
        assert!(PforPage::parse(&bad_rows, n).is_err());
        assert!(PforPage::parse(&bytes, 10).is_err());
    }
}
