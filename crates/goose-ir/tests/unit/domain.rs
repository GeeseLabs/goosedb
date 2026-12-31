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
    use goose_ir::ScalarValue::Boolean;
    use goose_ir::ScalarValue::Decimal128;
    use goose_ir::ScalarValue::Int64;
    use goose_ir::domain::DomainCut::*;
    use goose_ir::domain::*;
    use goose_ir::variant::VariantValue;
    use goose_ir::*;

    fn closed(lo: i64, hi: i64) -> ValueRange {
        ValueRange::closed(Int64(lo), Int64(hi)).unwrap()
    }

    fn domain(dt: DataType, ranges: Vec<ValueRange>) -> ProvenDomain {
        ProvenDomain::new(ValueDomain::try_from_parts(dt, ranges, false, false).unwrap())
    }

    fn point(v: ScalarValue) -> ProvenDomain {
        domain(v.data_type(), vec![ValueRange::point(v).unwrap()])
    }

    #[test]
    fn rejects_invalid_cuts_and_checks_both_endpoints() {
        assert!(ValueRange::new(End, Start).is_none());
        assert!(ValueRange::new(Before(Int64(1)), Before(Int64(1))).is_none());
        assert!(ValueRange::closed(Int64(1), ScalarValue::Int32(2)).is_none());
        for v in [
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Float32(f32::NAN),
            ScalarValue::Float64(f64::NAN),
            Decimal128(100, 2, 0),
            Decimal128(-100, 2, 0),
            Decimal128(1, 39, 0),
        ] {
            assert!(ValueRange::point(v.clone()).is_none());
            assert!(ValueRange::new(Start, Before(v.clone())).is_none());
            assert!(ValueRange::new(After(v.clone()), End).is_none());
            // Exercise the domain boundary independently of the public range constructor.
            let range = test_utils::unchecked_range(Start, Before(v.clone()));
            assert!(ValueDomain::try_from_parts(v.data_type(), vec![range], false, false).is_err());
        }
        let dt = DataType::Decimal(5, 2);
        for v in [Int64(0), Decimal128(1, 4, 2), Decimal128(1, 5, 1)] {
            for r in [
                ValueRange::new(Start, Before(v.clone())).unwrap(),
                ValueRange::new(After(v), End).unwrap(),
            ] {
                assert!(ValueDomain::try_from_parts(dt.clone(), vec![r], false, false).is_err());
            }
        }
        assert!(
            ValueDomain::try_from_parts(DataType::Decimal(39, 0), vec![], false, false).is_err()
        );
    }

    #[test]
    fn discrete_gaps_and_adjacency_use_the_declared_type() {
        let ints = |r| domain(DataType::Int64, vec![r]);
        for r in [
            ValueRange::new(After(Int64(1)), Before(Int64(2))).unwrap(),
            ValueRange::new(After(Int64(i64::MAX)), End).unwrap(),
            ValueRange::new(Start, Before(Int64(i64::MIN))).unwrap(),
        ] {
            assert!(ints(r).is_empty());
        }
        let one = point(Int64(1));
        let pair = one.union(&point(Int64(2)));
        assert_eq!(pair, ints(closed(1, 2)));
        assert!(ints(closed(1, 2)).is_subset_of(&pair));
        assert_eq!(one.complement().complement(), one);
        let full = ValueDomain::try_from_parts(
            DataType::Int64,
            vec![closed(i64::MIN, i64::MAX)],
            true,
            true,
        )
        .unwrap();
        assert_eq!(full, ValueDomain::all(DataType::Int64));
        assert!(!full.may_be_nan());
        assert_eq!(
            ProvenDomain::new(full).to_numeric_bound(),
            Some(NumericBound::Integer(i64::MIN.into(), i64::MAX.into()))
        );
        let both = point(Boolean(false)).union(&point(Boolean(true)));
        assert_eq!(
            both.union(&ProvenDomain::null_only(DataType::Boolean)),
            ProvenDomain::all(DataType::Boolean)
        );
        for dt in [
            DataType::Int8,
            DataType::Int16,
            DataType::Int32,
            DataType::Int64,
            DataType::UInt8,
            DataType::UInt16,
            DataType::UInt32,
            DataType::UInt64,
            DataType::Date32,
            DataType::TimestampMicros,
            DataType::Decimal(38, 2),
        ] {
            let all = ProvenDomain::all(dt.clone());
            assert!(all.complement().is_empty());
            assert_eq!(all, ProvenDomain::empty(dt).complement());
        }
    }

    #[test]
    fn disjoint_ranges_preserve_gaps_and_enclose_every_value() {
        let ints = |rs| domain(DataType::Int64, rs);
        let a = ints(vec![closed(7, 10), closed(1, 3), closed(2, 2)]);
        let b = ints(vec![closed(3, 8), closed(12, 13)]);
        let common = a.intersect(&b);
        assert_eq!(common, ints(vec![closed(3, 3), closed(7, 8)]));
        assert_eq!(a.union(&b), ints(vec![closed(1, 10), closed(12, 13)]));
        assert!(common.is_subset_of(&a));
        assert!(!ints(vec![closed(2, 8)]).is_subset_of(&a));
        assert!(a.intersect(&a.complement()).is_empty());
        assert_eq!(a.complement().complement(), a);
        assert_eq!(a.to_numeric_bound(), Some(NumericBound::Integer(1, 10)));
        assert_eq!(a.to_observed().ranges(), a.ranges());
        let other = point(Boolean(true));
        assert_eq!(a.intersect(&other), a);
        assert_eq!(a.union(&other), ProvenDomain::all(DataType::Int64));
        assert!(!a.is_subset_of(&other));
    }

    #[test]
    fn decimal_bounds_use_whole_coefficients() {
        let dt = DataType::Decimal(5, 2);
        let open = |hi| {
            let r = ValueRange::new(After(Decimal128(100, 5, 2)), Before(Decimal128(hi, 5, 2)));
            domain(dt.clone(), vec![r.unwrap()])
        };
        assert!(open(101).is_empty());
        assert_eq!(
            open(105).to_numeric_bound(),
            Some(NumericBound::Decimal(104, 2))
        );
        assert_eq!(
            ProvenDomain::all(dt).to_numeric_bound(),
            Some(NumericBound::Decimal(99_999, 2))
        );
    }

    #[test]
    fn special_values_and_literal_substitution() {
        for v in [Int64(42), ScalarValue::Utf8("goose".into())] {
            let p = point(v.clone());
            let null = ProvenDomain::null_only(v.data_type());
            assert_eq!(p.singleton_literal(), Some(v));
            assert_eq!(p.union(&null).singleton_literal(), None);
            assert_eq!(p.union(&null).intersect(&p.complement()), null);
        }
        for v in [
            ScalarValue::Float32(-0.0),
            ScalarValue::Float64(0.0),
            ScalarValue::Variant(VariantValue::int(1)),
        ] {
            let p = point(v);
            assert_eq!(p.singleton_literal(), None);
            assert_eq!(p.complement().may_be_nan(), p.data_type().is_float());
            assert_eq!(p.complement().complement(), p);
        }
        let nan = ValueDomain::try_from_parts(DataType::Float64, vec![], false, true).unwrap();
        assert!(!nan.is_empty());
        assert_eq!(
            nan.union(&nan.complement()),
            ValueDomain::all(DataType::Float64)
        );
        // Floating-point extrema and IEEE-754 adjacency: [-inf, +inf] covers all non-NaN non-NULL
        // floats, impossible open gaps collapse to empty, and adjacent representable floats merge.
        for (dt, neg_inf, min_fin, max_fin, pos_inf) in [
            (
                DataType::Float32,
                ScalarValue::Float32(f32::NEG_INFINITY),
                ScalarValue::Float32(f32::MIN),
                ScalarValue::Float32(f32::MAX),
                ScalarValue::Float32(f32::INFINITY),
            ),
            (
                DataType::Float64,
                ScalarValue::Float64(f64::NEG_INFINITY),
                ScalarValue::Float64(f64::MIN),
                ScalarValue::Float64(f64::MAX),
                ScalarValue::Float64(f64::INFINITY),
            ),
        ] {
            let full_float = ValueDomain::try_from_parts(
                dt.clone(),
                vec![ValueRange::closed(neg_inf.clone(), pos_inf.clone()).unwrap()],
                true,
                true,
            )
            .unwrap();
            assert_eq!(full_float, ValueDomain::all(dt.clone()));
            assert!(full_float.complement().is_empty());
            for impossible in [
                ValueRange::new(Start, Before(neg_inf.clone())).unwrap(),
                ValueRange::new(After(pos_inf.clone()), End).unwrap(),
                ValueRange::new(After(neg_inf.clone()), Before(min_fin.clone())).unwrap(),
                ValueRange::new(After(max_fin.clone()), Before(pos_inf.clone())).unwrap(),
            ] {
                assert!(
                    ValueDomain::try_from_parts(dt.clone(), vec![impossible], false, false)
                        .unwrap()
                        .is_empty()
                );
            }
            assert_eq!(
                point(max_fin.clone()).union(&point(pos_inf.clone())),
                domain(
                    dt.clone(),
                    vec![ValueRange::closed(max_fin, pos_inf.clone()).unwrap()]
                )
            );
            assert_eq!(
                point(neg_inf.clone()).union(&point(min_fin.clone())),
                domain(
                    dt.clone(),
                    vec![ValueRange::closed(neg_inf.clone(), min_fin).unwrap()]
                )
            );
            for inf in [neg_inf, pos_inf] {
                let p = point(inf.clone());
                assert_eq!(p.ranges()[0].exact_point(), Some(&inf));
                assert_eq!(p.complement().complement(), p);
            }
        }
        // Adjacent subnormals across signed zero merge into one contiguous range, and open gaps
        // between consecutive representable floats are empty.
        let neg_sub = ScalarValue::Float64(-f64::from_bits(1));
        let pos_sub = ScalarValue::Float64(f64::from_bits(1));
        let across_zero = point(neg_sub.clone())
            .union(&point(ScalarValue::Float64(-0.0)))
            .union(&point(pos_sub.clone()));
        assert_eq!(
            across_zero,
            domain(
                DataType::Float64,
                vec![ValueRange::closed(neg_sub, pos_sub).unwrap()]
            )
        );
        let one_next = ScalarValue::Float64(1.0_f64.next_up());
        assert!(
            domain(
                DataType::Float64,
                vec![ValueRange::new(After(ScalarValue::Float64(1.0)), Before(one_next)).unwrap()]
            )
            .is_empty()
        );

        // UTF-8 and Binary lexicographic minimum ("") and append-NUL successor: impossible gaps
        // collapse to empty, adjacent values merge, and singleton recognition is preserved.
        for (dt, empty_val, a, a_nul, a_nul2) in [
            (
                DataType::Utf8,
                ScalarValue::Utf8(String::new()),
                ScalarValue::Utf8("a".into()),
                ScalarValue::Utf8("a\0".into()),
                ScalarValue::Utf8("a\0\0".into()),
            ),
            (
                DataType::Binary,
                ScalarValue::Binary(Vec::new()),
                ScalarValue::Binary(b"a".to_vec()),
                ScalarValue::Binary(b"a\0".to_vec()),
                ScalarValue::Binary(b"a\0\0".to_vec()),
            ),
        ] {
            let empty_dom = ProvenDomain::empty(dt.clone());
            for impossible in [
                ValueRange::new(Start, Before(empty_val.clone())).unwrap(),
                ValueRange::new(After(a.clone()), Before(a_nul.clone())).unwrap(),
            ] {
                let d = domain(dt.clone(), vec![impossible]);
                assert!(d.is_empty());
                assert!(d.is_subset_of(&empty_dom));
            }
            let open_singleton = domain(
                dt.clone(),
                vec![ValueRange::new(After(a.clone()), Before(a_nul2)).unwrap()],
            );
            assert_eq!(open_singleton, point(a_nul.clone()));
            assert_eq!(open_singleton.singleton_literal(), Some(a_nul.clone()));

            assert_eq!(
                point(a.clone()).union(&point(a_nul.clone())),
                domain(
                    dt.clone(),
                    vec![ValueRange::closed(a.clone(), a_nul).unwrap()]
                )
            );
            for v in [empty_val, a] {
                let p = point(v.clone());
                assert_eq!(p.singleton_literal(), Some(v));
                assert_eq!(p.complement().complement(), p);
            }
            let all_lex = ProvenDomain::all(dt.clone());
            assert!(all_lex.complement().is_empty());
            assert_eq!(empty_dom.complement(), all_lex);
        }
    }

    #[test]
    fn from_predicate_unwraps_lossless_widening_integer_casts() {
        let day = Field::nullable("day", DataType::Int32).with_id(ColumnId(1));
        let small = Field::nullable("small", DataType::Int16).with_id(ColumnId(2));
        let unsigned = Field::non_null("unsigned", DataType::UInt32).with_id(ColumnId(3));
        let big = Field::nullable("big", DataType::Int64).with_id(ColumnId(4));
        let schema = Schema::new(vec![day.clone(), small.clone(), unsigned.clone(), big]);
        let index = properties::SchemaSlotIndex::new(&schema);

        let i32_closed = |lo: i32, hi: i32| {
            domain(
                DataType::Int32,
                vec![ValueRange::closed(ScalarValue::Int32(lo), ScalarValue::Int32(hi)).unwrap()],
            )
        };

        // Unbound column refs do not resolve; bound CAST(day AS Int64) BETWEEN 58 AND 73
        // resolves to exact Int32 [58, 73].
        let unbound_between = Expr::Between {
            expr: Box::new(Expr::Cast {
                expr: Box::new(col("day")),
                data_type: DataType::Int64,
            }),
            low: Box::new(lit(58_i64)),
            high: Box::new(lit(73_i64)),
            negated: false,
        };
        assert_eq!(
            ProvenDomain::from_predicate(&unbound_between, &schema),
            None
        );
        {
            let day_expr = col_ref(&day);
            let widened = Expr::Cast {
                expr: Box::new(day_expr),
                data_type: DataType::Int64,
            };
            let between = Expr::Between {
                expr: Box::new(widened.clone()),
                low: Box::new(lit(58_i64)),
                high: Box::new(lit(73_i64)),
                negated: false,
            };
            let expected = i32_closed(58, 73);
            assert_eq!(
                ProvenDomain::from_predicate(&between, &schema),
                Some((0, expected.clone()))
            );
            assert_eq!(
                ProvenDomain::from_predicate_with_index(&between, &index),
                Some((0, expected.clone()))
            );

            // Flipped comparison (`73 >= CAST(day AS Int64)`) and conjunction (`>= 58 AND <= 73`).
            let conj = widened
                .clone()
                .gte(lit(58_i64))
                .and(lit(73_i64).gte(widened.clone()));
            assert_eq!(
                ProvenDomain::from_predicate(&conj, &schema),
                Some((0, expected))
            );

            // NOT BETWEEN excludes [58, 73] AND excludes NULL.
            let not_between = Expr::Between {
                expr: Box::new(widened.clone()),
                low: Box::new(lit(58_i64)),
                high: Box::new(lit(73_i64)),
                negated: true,
            };
            let (_, neg_dom) = ProvenDomain::from_predicate(&not_between, &schema).unwrap();
            assert!(!neg_dom.may_be_null());
            assert_eq!(
                neg_dom,
                i32_closed(i32::MIN, 57).union(&i32_closed(74, i32::MAX))
            );

            // IN list, NOT IN with NULL, IS NULL, and IS NOT NULL preserve 3VL semantics.
            let in_list = Expr::InList {
                expr: Box::new(widened.clone()),
                list: vec![lit(10_i64), lit(12_i64)],
                negated: false,
            };
            assert_eq!(
                ProvenDomain::from_predicate(&in_list, &schema),
                Some((
                    0,
                    point(ScalarValue::Int32(10)).union(&point(ScalarValue::Int32(12)))
                ))
            );
            let not_in_with_null = Expr::InList {
                expr: Box::new(widened.clone()),
                list: vec![
                    lit(10_i64),
                    Expr::Literal(ScalarValue::Null(DataType::Int64)),
                ],
                negated: true,
            };
            assert_eq!(
                ProvenDomain::from_predicate(&not_in_with_null, &schema),
                Some((0, ProvenDomain::empty(DataType::Int32)))
            );
            assert_eq!(
                ProvenDomain::from_predicate(&is_null(widened.clone()), &schema),
                Some((0, ProvenDomain::null_only(DataType::Int32)))
            );
            assert_eq!(
                ProvenDomain::from_predicate(&is_not_null(widened), &schema),
                Some((0, ProvenDomain::null_only(DataType::Int32).complement()))
            );
        }

        // Nested lossless widening chain (Int16 -> Int32 -> Int64) and unsigned -> wider signed
        // (UInt32 -> Int64).
        let nested = Expr::Cast {
            expr: Box::new(Expr::Cast {
                expr: Box::new(col_ref(&small)),
                data_type: DataType::Int32,
            }),
            data_type: DataType::Int64,
        };
        assert_eq!(
            ProvenDomain::from_predicate(&nested.eq(lit(42_i64)), &schema),
            Some((1, point(ScalarValue::Int16(42))))
        );
        let u32_to_i64 = Expr::Cast {
            expr: Box::new(col_ref(&unsigned)),
            data_type: DataType::Int64,
        };
        assert_eq!(
            ProvenDomain::from_predicate(&u32_to_i64.clone().eq(lit(100_i64)), &schema),
            Some((2, point(ScalarValue::UInt32(100))))
        );

        // Negative cases: out-of-range literals, narrowing casts, signedness-losing casts,
        // float casts, TryCast, and column-to-column comparisons must fail closed (`None`).
        for rejected in [
            // Out-of-range Int64 literal for Int32 / UInt32
            Expr::Cast {
                expr: Box::new(col_ref(&day)),
                data_type: DataType::Int64,
            }
            .lt(lit(i64::from(i32::MAX) + 1)),
            Expr::Cast {
                expr: Box::new(col_ref(&day)),
                data_type: DataType::Int64,
            }
            .eq(lit(i64::from(i32::MIN) - 1)),
            u32_to_i64.eq(lit(-1_i64)),
            Expr::InList {
                expr: Box::new(Expr::Cast {
                    expr: Box::new(col_ref(&small)),
                    data_type: DataType::Int64,
                }),
                list: vec![lit(1_i64), lit(100_000_i64)],
                negated: false,
            },
            // Narrowing Int64 -> Int32
            Expr::Cast {
                expr: Box::new(col("big")),
                data_type: DataType::Int32,
            }
            .eq(lit(10_i32)),
            // Signed -> Unsigned (Int32 -> UInt64) and same-width Unsigned -> Signed (UInt32 ->
            // Int32)
            Expr::Cast {
                expr: Box::new(col_ref(&day)),
                data_type: DataType::UInt64,
            }
            .eq(Expr::Literal(ScalarValue::UInt64(10))),
            Expr::Cast {
                expr: Box::new(col_ref(&unsigned)),
                data_type: DataType::Int32,
            }
            .eq(lit(10_i32)),
            // Non-integer target (Int32 -> Float64) and TryCast
            Expr::Cast {
                expr: Box::new(col_ref(&day)),
                data_type: DataType::Float64,
            }
            .eq(lit(10.0_f64)),
            Expr::TryCast {
                expr: Box::new(col_ref(&day)),
                data_type: DataType::Int64,
            }
            .eq(lit(10_i64)),
            // Column-to-column comparison
            Expr::Cast {
                expr: Box::new(col_ref(&day)),
                data_type: DataType::Int64,
            }
            .eq(col("big")),
        ] {
            assert_eq!(
                ProvenDomain::from_predicate(&rejected, &schema),
                None,
                "expected None for {rejected:?}"
            );
        }

        // Scan range selectivity and closed-range merging use exact Int32 bounds under widening
        // Cast rather than falling back to default 0.15 selectivity.
        struct DayStats;
        impl StatisticsProvider for DayStats {
            fn table_stats(&self, _: &str) -> Option<TableStatistics> {
                Some(TableStatistics {
                    num_rows: Some(stats::Estimate::Exact {
                        value: 32_768,
                        source: stats::Provenance::ParquetFooter,
                    }),
                    total_byte_size: None,
                })
            }
            fn column_stats(&self, _: &str, col: &str) -> Option<ColumnStatistics> {
                (col == "day").then_some(ColumnStatistics {
                    min_value: Some(ScalarValue::Int32(0)),
                    max_value: Some(ScalarValue::Int32(255)),
                    null_count: Some(0),
                    nan_count: None,
                    distinct_count: None,
                })
            }
        }

        let spec = TableScanSpec::new("facts", Schema::new(vec![day.clone()]));
        let filter = Expr::Between {
            expr: Box::new(Expr::Cast {
                expr: Box::new(col_ref(&day)),
                data_type: DataType::Int64,
            }),
            low: Box::new(lit(58_i64)),
            high: Box::new(lit(73_i64)),
            negated: false,
        };
        let card = stats::scan_cardinality(
            &spec,
            std::slice::from_ref(&filter),
            Some(&DayStats),
            None,
            None,
        )
        .unwrap()
        .cardinality();
        assert_eq!(card.est_rows, 2_048.0);
        let overlap = Expr::Between {
            expr: Box::new(Expr::Cast {
                expr: Box::new(col_ref(&day)),
                data_type: DataType::Int64,
            }),
            low: Box::new(lit(70_i64)),
            high: Box::new(lit(80_i64)),
            negated: false,
        };
        assert_eq!(
            stats::merge_closed_ranges(&filter, &overlap, &spec.schema),
            Some(Expr::Between {
                expr: Box::new(col_ref(&day)),
                low: Box::new(Expr::Literal(ScalarValue::Int32(58))),
                high: Box::new(Expr::Literal(ScalarValue::Int32(80))),
                negated: false,
            })
        );
    }
}
