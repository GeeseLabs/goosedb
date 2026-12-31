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
    use goose_ir::domain::DomainCut as Cut;
    use goose_ir::stats::test_utils::*;
    use goose_ir::stats::*;
    use goose_ir::*;

    fn estimate(
        filters: &[Expr],
        field: &Field,
        lo: ScalarValue,
        hi: ScalarValue,
        null_count: u64,
    ) -> f64 {
        estimate_filter_selectivity(
            filters,
            &Schema::new(vec![field.clone()]),
            |_| {
                Some((
                    ColumnStatistics {
                        min_value: Some(lo.clone()),
                        max_value: Some(hi.clone()),
                        null_count: Some(null_count),
                        nan_count: None,
                        distinct_count: Some(goose_ir::stats::Estimate::Exact {
                            value: 100,
                            source: goose_ir::stats::Provenance::Catalog,
                        }),
                    },
                    100.0,
                ))
            },
            |_| 0.5,
        )
        .unwrap()
    }

    #[test]
    fn mixed_disjunctions_require_disjoint_arms_and_statistics() {
        let a = Field::new("a", DataType::Int64, true).with_id(goose_types::next_column_id());
        let b = Field::new("b", DataType::Int64, true).with_id(goose_types::next_column_id());
        let schema = Schema::new(vec![a.clone(), b.clone()]);
        let eq = |f, v: i64| binary(col_ref(f), BinaryOp::Eq, goose_ir::lit(v));
        let arm = |key| binary(eq(&a, key), BinaryOp::And, eq(&b, 1));
        let expr = |key| binary(eq(&a, 1), BinaryOp::Or, arm(key));
        let column = |_: &Field| {
            Some((
                ColumnStatistics {
                    min_value: Some(ScalarValue::Int64(1)),
                    max_value: Some(ScalarValue::Int64(10)),
                    distinct_count: None,
                    null_count: Some(0),
                    nan_count: None,
                },
                100.0,
            ))
        };
        let frequencies = |_: &Field, _: &ScalarValue| Some(0.1);
        let (fraction, _) =
            disjoint_branch_fraction(&expr(2), &schema, &column, &frequencies).unwrap();
        // P(a = 1) + backoff(P(a = 2), P(b = 1)) over disjoint arms: 0.1 + 0.1 * sqrt(0.1).
        let expected_arm2 = 0.1_f64 * 0.1_f64.sqrt();
        let expected_or = 0.1_f64 + expected_arm2;
        assert_eq!(fraction, expected_or);
        assert_eq!(
            disjoint_branch_fraction(&expr(1), &schema, &column, &frequencies),
            None
        );
        assert_eq!(
            disjoint_branch_fraction(
                &expr(2),
                &schema,
                &|f| (f.name == "a").then(|| column(f).unwrap()),
                &frequencies
            ),
            None
        );
        // Works inside a multi-conjunct filter when other conjuncts touch disjoint columns.
        let c = Field::new("c", DataType::Int64, true).with_id(goose_types::next_column_id());
        let wide_schema = Schema::new(vec![a.clone(), b.clone(), c.clone()]);
        let combined = with_frequency(
            &[eq(&c, 5), expr(2)],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert_eq!(combined, 0.1_f64 * expected_or.sqrt());
        // Overlapping outer column does not double-count via disjoint_branch_fraction.
        let overlapping = with_frequency(
            &[eq(&a, 1), expr(2)],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert_eq!(overlapping, 0.1_f64 * 0.5_f64.sqrt());
        // Two disjoint OR terms sharing a column do not multiply both via
        // disjoint_branch_fraction; the second falls back to avoid double-counting `a`.
        let second_or = binary(
            eq(&a, 1),
            BinaryOp::Or,
            binary(eq(&a, 2), BinaryOp::And, eq(&c, 5)),
        );
        let shared_ors = with_frequency(
            &[expr(2), second_or],
            &wide_schema,
            column,
            frequencies,
            |_| 0.5,
        )
        .unwrap();
        assert_eq!(shared_ors, expected_or * 0.5_f64.sqrt());
        // Nullable OR arm (a = 1 OR a IS NULL) cannot prove disjointness.
        let nullable_arm = binary(eq(&a, 1), BinaryOp::Or, Expr::IsNull(Box::new(col_ref(&a))));
        let with_nullable = binary(nullable_arm, BinaryOp::Or, arm(2));
        assert_eq!(
            disjoint_branch_fraction(&with_nullable, &schema, &column, &frequencies),
            None
        );
    }

    #[test]
    fn source_frequencies_cover_distinct_in_list_members_and_null_truth() {
        let field = Field::new("k", DataType::Int64, true).with_id(next_column_id());
        let schema = Schema::new(vec![field.clone()]);
        let filter = |negated| Expr::InList {
            expr: Box::new(col_ref(&field)),
            list: vec![
                goose_ir::lit(2_i64),
                goose_ir::lit(7_i64),
                goose_ir::lit(2_i64),
                Expr::Literal(ScalarValue::Null(DataType::Int64)),
            ],
            negated,
        };
        let estimate = |expr| {
            with_frequency(
                &[expr],
                &schema,
                |_| {
                    Some((
                        ColumnStatistics {
                            min_value: Some(ScalarValue::Int64(1)),
                            max_value: Some(ScalarValue::Int64(9)),
                            distinct_count: None,
                            null_count: Some(20),
                            nan_count: None,
                        },
                        100.0,
                    ))
                },
                |_, v| match v {
                    ScalarValue::Int64(2) => Some(0.50),
                    ScalarValue::Int64(7) => Some(0.125),
                    _ => None,
                },
                |_| panic!("unhandled literal list"),
            )
            .unwrap()
        };
        assert_eq!(estimate(filter(false)), 0.625);
        assert_eq!(estimate(filter(true)), 0.0);
        assert_eq!(
            estimate(binary(
                filter(false),
                BinaryOp::Or,
                goose_ir::is_null(col_ref(&field))
            )),
            0.825
        );
    }

    #[test]
    fn overlapping_closed_ranges_preserve_exact_endpoints_and_column_identity() {
        let field = Field::new("k", DataType::Decimal(16, 2), true).with_id(next_column_id());
        let schema = Schema::new(vec![
            field.clone(),
            Field::new("x", DataType::Int64, true).with_id(next_column_id()),
        ]);
        let k = col_ref(&field);
        let between = |key: &Expr, lo, hi| Expr::Between {
            expr: Box::new(key.clone()),
            low: Box::new(Expr::Literal(lo)),
            high: Box::new(Expr::Literal(hi)),
            negated: false,
        };
        let dec = |x| ScalarValue::Decimal128(x, 16, 2);
        let a = between(&k, dec(100), dec(1100));
        let b = binary(k.clone(), BinaryOp::GtEq, goose_ir::lit(10_i64)).and(binary(
            k.clone(),
            BinaryOp::LtEq,
            goose_ir::lit(20_i64),
        ));
        assert_eq!(
            merge_closed_ranges(&a, &b, &schema),
            Some(between(&k, dec(100), dec(2000)))
        );
        for (lo, hi) in [
            (dec(1101), dec(1200)),
            (ScalarValue::Null(DataType::Int64), dec(1500)),
            (ScalarValue::Float64(8.0), ScalarValue::Float64(12.0)),
            (ScalarValue::Decimal128(10999, 16, 3), dec(1500)),
        ] {
            assert!(merge_closed_ranges(&a, &between(&k, lo, hi), &schema).is_none());
        }
        let other = between(
            &col_ref(schema.field(1)),
            ScalarValue::Int64(10),
            ScalarValue::Int64(20),
        );
        assert!(merge_closed_ranges(&a, &other, &schema).is_none());
    }

    #[test]
    fn intersects_stacked_bounds_and_unions_disjoint_ranges_with_nulls() {
        let field = Field::new("k", DataType::Int64, true).with_id(next_column_id());
        let col = col_ref(&field);
        let formats = |n| Expr::Literal(ScalarValue::Int64(n));
        let est = |filters: &[Expr]| {
            estimate(
                filters,
                &field,
                ScalarValue::Int64(0),
                ScalarValue::Int64(9),
                20,
            )
        };
        let bound = col.clone().gte(formats(3));
        assert_eq!(
            est(&[bound.clone(), col.clone().lte(formats(5)), bound]),
            0.24
        );
        assert_eq!(
            est(&[col.clone().gte(formats(5)), col.clone().lt(formats(5))]),
            0.0
        );
        let union = binary(
            col.clone().lt(formats(2)),
            BinaryOp::Or,
            col.clone().gte(formats(8)),
        );
        assert_eq!(est(&[union]), 0.32000000000000006);
        let null_or_high = binary(
            Expr::IsNull(Box::new(col.clone())),
            BinaryOp::Or,
            col.clone().gte(formats(8)),
        );
        assert_eq!(est(&[null_or_high]), 0.36000000000000004);
        let not_between = Expr::Between {
            expr: Box::new(col.clone()),
            negated: true,
            low: Box::new(formats(2)),
            high: Box::new(Expr::Literal(ScalarValue::Null(DataType::Int64))),
        };
        assert_eq!(est(&[not_between]), 0.16000000000000003);
        assert_eq!(est(&[Expr::IsNull(Box::new(col))]), 0.2);
    }

    #[test]
    fn retains_discrete_point_mass_at_uint64_limit() {
        let field = Field::new("k", DataType::UInt64, false).with_id(next_column_id());
        let col = col_ref(&field);
        let lit = |n| Expr::Literal(ScalarValue::UInt64(n));
        let pred = [col.clone().gt(lit(u64::MAX - 1)), col.lte(lit(u64::MAX))];
        let sel = estimate(
            &pred,
            &field,
            ScalarValue::UInt64(0),
            ScalarValue::UInt64(u64::MAX),
            0,
        );
        assert!(sel > 0.0 && sel == 1.0 / (u64::MAX as f64 + 1.0));
    }

    #[test]
    fn float_extrema_and_long_string_prefixes_are_bounded() {
        let floating = Field::new("f", DataType::Float64, false).with_id(next_column_id());
        let filters = [col_ref(&floating).lt(Expr::Literal(ScalarValue::Float64(0.0)))];
        for (lo, hi) in [(-f64::MAX, f64::MAX), (f64::NEG_INFINITY, f64::INFINITY)] {
            let est = estimate(
                &filters,
                &floating,
                ScalarValue::Float64(lo),
                ScalarValue::Float64(hi),
                0,
            );
            assert_eq!(est, 0.5);
        }
        let text = Field::new("s", DataType::Utf8, false).with_id(next_column_id());
        let val = |tail| ScalarValue::Utf8(format!("prefix-shared-by-every-key-{tail}"));
        let filter = col_ref(&text).lt(Expr::Literal(val("m")));
        let est = estimate(&[filter], &text, val("a"), val("z"), 0);
        assert_eq!(est, 0.48);
    }

    fn distribution(
        lo: &ScalarValue,
        hi: &ScalarValue,
        distinct: Option<u64>,
    ) -> ColumnDistribution {
        ColumnDistribution::new(
            ColumnStatistics {
                min_value: Some(lo.clone()),
                max_value: Some(hi.clone()),
                distinct_count: distinct.map(|value| Estimate::Exact {
                    value,
                    source: Provenance::Catalog,
                }),
                ..Default::default()
            },
            100.,
            &Field::new("k", lo.data_type(), false),
        )
    }

    #[test]
    fn open_continuous_intervals_keep_their_mass_at_any_point_estimate() {
        let number = ScalarValue::Float64;
        let text = |value: &str| ScalarValue::Utf8(value.to_owned());
        for (lo, hi, a, b) in [
            (number(0.0), number(1000.0), number(100.0), number(150.0)),
            (text("a"), text("z"), text("m"), text("n")),
        ] {
            for distinct in [None, Some(2)] {
                let distribution = distribution(&lo, &hi, distinct);
                let a_before = Cut::Before(a.clone());
                let a_after = Cut::After(a.clone());
                let b_before = Cut::Before(b.clone());
                let mass = distribution.range_mass(&a_after, &b_before);
                assert!(mass > 0.0);
                assert!(mass <= distribution.range_mass(&Cut::Start, &b_before));
                assert!(
                    distribution.range_mass(&Cut::Start, &a_after)
                        <= distribution.range_mass(&Cut::Start, &b_before)
                );
                assert_eq!(
                    distribution.range_mass(&a_before, &a_after),
                    distinct.map_or(0.05, |n| 1.0 / n as f64)
                );
            }
        }
    }

    #[test]
    fn full_string_range_has_unit_mass_when_endpoint_keys_share_interpolation_bytes() {
        let lo = ScalarValue::Utf8("a".into());
        let hi = ScalarValue::Utf8("a\0".into());
        let distribution = distribution(&lo, &hi, Some(2));
        assert_eq!(
            distribution.range_mass(&Cut::Before(lo), &Cut::After(hi)),
            1.0
        );
    }
}
