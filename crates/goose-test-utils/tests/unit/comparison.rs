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
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_test_utils::comparison::*;
    use goose_vector::RowVector;

    const PARALLEL_SUM: &str = "four drivers add partial sums in arbitrary order";

    fn f(v: f64) -> ScalarValue {
        ScalarValue::Float64(v)
    }

    fn i(v: i64) -> ScalarValue {
        ScalarValue::Int64(v)
    }

    fn rows(values: &[&[ScalarValue]]) -> Vec<Vec<ScalarValue>> {
        values.iter().map(|row| row.to_vec()).collect()
    }

    fn ulp(max: u32) -> Comparison {
        Comparison::Ulp {
            max,
            justification: PARALLEL_SUM,
        }
    }

    #[test]
    fn exact_is_the_default_and_rejects_one_ulp() {
        let next = f64::from_bits(0.1f64.to_bits() + 1);
        let err = compare_rows(
            &rows(&[&[f(0.1)]]),
            &rows(&[&[f(next)]]),
            &ResultPolicy::ordered(),
        )
        .unwrap_err();
        for part in [
            "Exact",
            "0x3fb999999999999a",
            "0x3fb999999999999b",
            "ulp distance 1",
            "abs delta 1.3877787807814457e-17",
        ] {
            assert!(err.message.contains(part), "{part} missing from {err}");
        }
    }

    #[test]
    fn sql_identity_equates_nans_and_signed_zeros_but_bits_do_not() {
        let quiet = f64::NAN;
        let payload = f64::from_bits(quiet.to_bits() | 1);
        let sql = ResultPolicy::ordered();
        assert!(compare_rows(&rows(&[&[f(quiet)]]), &rows(&[&[f(payload)]]), &sql).is_ok());
        assert!(compare_rows(&rows(&[&[f(0.0)]]), &rows(&[&[f(-0.0)]]), &sql).is_ok());
        let bits = ResultPolicy::ordered().bitwise();
        assert!(compare_rows(&rows(&[&[f(quiet)]]), &rows(&[&[f(payload)]]), &bits).is_err());
        assert!(compare_rows(&rows(&[&[f(0.0)]]), &rows(&[&[f(-0.0)]]), &bits).is_err());
    }

    #[test]
    fn bounds_never_admit_nan_infinity_or_sign_changes() {
        let policy = ResultPolicy::ordered().with_column(0, ulp(u32::MAX));
        for (e, a) in [
            (f64::NAN, 1.0),
            (1.0, f64::NAN),
            (f64::INFINITY, f64::MAX),
            (f64::INFINITY, f64::NEG_INFINITY),
        ] {
            assert!(
                compare_rows(&rows(&[&[f(e)]]), &rows(&[&[f(a)]]), &policy).is_err(),
                "{e} vs {a}"
            );
        }
        let relative = ResultPolicy::ordered().with_column(
            0,
            Comparison::Relative {
                max: 1e-6,
                justification: PARALLEL_SUM,
            },
        );
        // No absolute floor: a zero expectation admits only zero.
        assert!(compare_rows(&rows(&[&[f(0.0)]]), &rows(&[&[f(1e-300)]]), &relative).is_err());
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(1.0 + 1e-7)]]), &relative).is_ok());
    }

    #[test]
    fn ulp_bounds_are_inclusive_and_symmetric_across_zero() {
        assert_eq!(ulp_distance_f64(-0.0, 0.0), Some(0));
        assert_eq!(
            ulp_distance_f64(-f64::from_bits(1), f64::from_bits(1)),
            Some(2)
        );
        assert_eq!(
            ulp_distance_f32(1.0, f32::from_bits(1.0f32.to_bits() + 3)),
            Some(3)
        );
        let two = f64::from_bits(1.0f64.to_bits() + 2);
        let three = f64::from_bits(1.0f64.to_bits() + 3);
        let policy = ResultPolicy::ordered().with_column(0, ulp(2));
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(two)]]), &policy).is_ok());
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(three)]]), &policy).is_err());
    }

    #[test]
    fn bounded_policies_reject_exact_types_and_malformed_bounds() {
        let policy = ResultPolicy::ordered().with_column(0, ulp(4));
        let err = compare_rows(&rows(&[&[i(1)]]), &rows(&[&[i(1)]]), &policy).unwrap_err();
        assert!(err.message.contains("floating-point"), "{err}");
        let decimal = ScalarValue::Decimal128(15, 4, 1);
        let err =
            compare_rows(&[vec![decimal.clone()]], &rows(&[&[decimal]]), &policy).unwrap_err();
        assert!(err.message.contains("floating-point"), "{err}");
        for bad in [
            Comparison::Ulp {
                max: 1,
                justification: " ",
            },
            Comparison::Ulp {
                max: 0,
                justification: PARALLEL_SUM,
            },
            Comparison::Relative {
                max: -1e-9,
                justification: PARALLEL_SUM,
            },
            Comparison::Relative {
                max: f64::INFINITY,
                justification: PARALLEL_SUM,
            },
            Comparison::Relative {
                max: f64::NAN,
                justification: PARALLEL_SUM,
            },
            Comparison::Relative {
                max: 1.0,
                justification: PARALLEL_SUM,
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
            let policy = ResultPolicy::ordered().with_column(0, bad);
            assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(1.0)]]), &policy).is_err());
        }
        let bits = ResultPolicy::ordered().bitwise().with_column(0, ulp(1));
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(1.0)]]), &bits).is_err());
        let out_of_range = ResultPolicy::ordered().with_column(3, ulp(1));
        assert!(compare_rows(&rows(&[&[f(1.0)]]), &rows(&[&[f(1.0)]]), &out_of_range).is_err());
    }

    #[test]
    fn integers_and_decimals_compare_by_type_and_exact_value() {
        let policy = ResultPolicy::ordered();
        let big = i64::MAX;
        // Adjacent integers that collapse to the same float stay distinct.
        assert!(compare_rows(&rows(&[&[i(big)]]), &rows(&[&[i(big - 1)]]), &policy).is_err());
        assert!(
            compare_rows(
                &rows(&[&[ScalarValue::Int32(1)]]),
                &rows(&[&[i(1)]]),
                &policy
            )
            .is_err()
        );
        let d = |v, p, s| ScalarValue::Decimal128(v, p, s);
        assert!(compare_rows(&rows(&[&[d(15, 4, 1)]]), &rows(&[&[d(15, 4, 1)]]), &policy).is_ok());
        assert!(
            compare_rows(&rows(&[&[d(15, 4, 1)]]), &rows(&[&[d(150, 5, 2)]]), &policy).is_err()
        );
        assert!(compare_rows(&rows(&[&[d(15, 4, 1)]]), &rows(&[&[d(15, 5, 1)]]), &policy).is_err());
        assert!(compare_rows(&rows(&[&[f(1.5)]]), &rows(&[&[d(15, 4, 1)]]), &policy).is_err());
        let null = ScalarValue::Null(DataType::Int64);
        assert!(compare_rows(&[vec![null.clone()]], &rows(&[&[i(0)]]), &policy).is_err());
        assert!(compare_rows(&[vec![null.clone()]], &rows(&[&[null]]), &policy).is_ok());
    }

    #[test]
    fn row_and_column_counts_are_checked_independently() {
        let policy = ResultPolicy::unordered();
        let err = compare_rows(&rows(&[&[i(1)]]), &rows(&[]), &policy).unwrap_err();
        assert!(err.message.contains("row count mismatch"), "{err}");
        let err = compare_rows(&rows(&[&[i(1)]]), &rows(&[&[i(1), i(2)]]), &policy).unwrap_err();
        assert!(err.message.contains("column count mismatch"), "{err}");
    }

    #[test]
    fn unordered_results_keep_duplicate_multiplicity() {
        let policy = ResultPolicy::unordered();
        let expected = rows(&[&[i(1)], &[i(1)], &[i(2)]]);
        assert!(compare_rows(&expected, &rows(&[&[i(2)], &[i(1)], &[i(1)]]), &policy).is_ok());
        assert!(compare_rows(&expected, &rows(&[&[i(1)], &[i(2)], &[i(2)]]), &policy).is_err());
        let ordered = ResultPolicy::ordered();
        assert!(compare_rows(&expected, &rows(&[&[i(2)], &[i(1)], &[i(1)]]), &ordered).is_err());
    }

    #[test]
    fn bounded_unordered_matching_is_one_to_one_and_does_not_sort_approximately() {
        let one = 1.0f64;
        let up = f64::from_bits(one.to_bits() + 1);
        let up2 = f64::from_bits(one.to_bits() + 2);
        let policy = ResultPolicy::unordered().with_column(1, ulp(1));
        // A greedy first-fit match would pair expected `1` with actual `up` and strand `up2`.
        let expected = rows(&[&[i(7), f(one)], &[i(7), f(up2)]]);
        let actual = rows(&[&[i(7), f(up)], &[i(7), f(one)]]);
        assert!(compare_rows(&expected, &actual, &policy).is_ok());
        // Two expected rows cannot share one actual row.
        let doubled = rows(&[&[i(7), f(one)], &[i(7), f(one)]]);
        let spread = rows(&[&[i(7), f(up)], &[i(7), f(up2 + 1.0)]]);
        assert!(compare_rows(&doubled, &spread, &policy).is_err());
        // Exact key columns still separate groups.
        let shifted = rows(&[&[i(7), f(one)], &[i(8), f(up2)]]);
        assert!(compare_rows(&expected, &shifted, &policy).is_err());
    }

    #[test]
    fn batches_compare_schema_names_types_and_nullability() {
        let schema = |name: &str, data_type: DataType, nullable| {
            Arc::new(Schema::new(vec![Field::new(name, data_type, nullable)]))
        };
        let batch = |schema: Arc<Schema>, value: ScalarValue| {
            let column =
                goose_vector::Vector::from_scalars(&schema.fields[0].data_type, &[value]).unwrap();
            RowVector::new(schema, vec![column]).unwrap()
        };
        let policy = ResultPolicy::ordered();
        let base = batch(schema("x", DataType::Int64, false), i(1));
        assert!(
            compare_batches(
                std::slice::from_ref(&base),
                std::slice::from_ref(&base),
                &policy
            )
            .is_ok()
        );
        for other in [
            batch(schema("y", DataType::Int64, false), i(1)),
            batch(schema("x", DataType::Int64, true), i(1)),
            batch(schema("x", DataType::Int32, false), ScalarValue::Int32(1)),
        ] {
            let err = compare_batches(std::slice::from_ref(&base), &[other], &policy).unwrap_err();
            assert!(err.message.contains("schema mismatch"), "{err}");
        }
        let float = batch(schema("x", DataType::Float64, false), f(1.0));
        let int_policy = ResultPolicy::ordered().with_column(0, ulp(1));
        assert!(
            compare_batches(
                std::slice::from_ref(&float),
                std::slice::from_ref(&float),
                &int_policy
            )
            .is_ok()
        );
        assert!(
            compare_batches(
                std::slice::from_ref(&base),
                std::slice::from_ref(&base),
                &int_policy
            )
            .is_err()
        );
    }

    #[test]
    fn canonical_text_is_lossless_for_floats() {
        let tiny = 0.1 + 0.2;
        assert_eq!(canonical_text(&f(tiny)), "0.30000000000000004");
        assert_eq!(canonical_text(&f(-0.0)), "0");
        assert_eq!(canonical_text(&f(f64::NAN)), "NaN");
        assert_eq!(canonical_text(&f(f64::NEG_INFINITY)), "-inf");
        assert_eq!(canonical_text(&ScalarValue::Float32(0.1)), "0.1");
        assert_eq!(
            canonical_text(&ScalarValue::Decimal128(1500, 6, 3)),
            "1.500"
        );
        assert_eq!(
            tiny.to_string().parse::<f64>().unwrap().to_bits(),
            tiny.to_bits()
        );
    }

    #[test]
    fn empty_results_admit_valid_float_policies_and_still_reject_invalid_ones() {
        let valid = ResultPolicy::ordered().with_column(0, ulp(2));
        assert!(compare_rows(&[], &[], &valid).is_ok());
        assert!(compare_batches(&[], &[], &valid).is_ok());

        let bad_bound = ResultPolicy::ordered().with_column(
            0,
            Comparison::Ulp {
                max: 0,
                justification: PARALLEL_SUM,
            },
        );
        assert!(compare_rows(&[], &[], &bad_bound).is_err());
        let bitwise_conflict = ResultPolicy::ordered().bitwise().with_column(0, ulp(1));
        assert!(compare_rows(&[], &[], &bitwise_conflict).is_err());

        let float_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Float64, true)]));
        let int_schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, true)]));
        let empty_float = RowVector::empty(float_schema);
        let empty_int = RowVector::empty(int_schema);

        assert!(
            compare_batches(
                std::slice::from_ref(&empty_float),
                std::slice::from_ref(&empty_float),
                &valid,
            )
            .is_ok()
        );
        let err = compare_batches(
            std::slice::from_ref(&empty_int),
            std::slice::from_ref(&empty_int),
            &valid,
        )
        .unwrap_err();
        assert!(err.message.contains("floating-point"), "{err}");

        let out_of_range = ResultPolicy::ordered().with_column(3, ulp(1));
        let err = compare_batches(
            std::slice::from_ref(&empty_float),
            std::slice::from_ref(&empty_float),
            &out_of_range,
        )
        .unwrap_err();
        assert!(err.message.contains("column 3"), "{err}");
    }
}
