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

#[path = "stats"]
mod cardinality {
    mod join_risk;
}
#[path = "stats/evidence.rs"]
mod evidence;
#[path = "stats/range_selectivity.rs"]
mod range_selectivity;
#[path = "stats/reduction.rs"]
mod reduction;
#[path = "stats/scan.rs"]
mod scan;

mod domain_tests {
    use goose_ir::stats::*;
    use goose_ir::*;

    #[test]
    fn many_to_many_domains_and_group_counts() {
        let side = |n| CardinalityEstimate {
            est_rows: n,
            base_rows: n,
        };
        let rows = |kind, filter: Option<&Expr>| {
            estimate_join_cardinality_with_ndvs(
                side(1000.),
                side(500.),
                kind,
                1,
                &[(Some(20), Some(10))],
                filter,
            )
            .est_rows
        };
        assert_eq!(rows(JoinType::Inner, None), 25_000.);
        assert_eq!(rows(JoinType::LeftSemi, None), 500.);
        assert_eq!(rows(JoinType::Left, Some(&goose_ir::lit(false))), 1000.);
        assert_eq!(estimate_group_count(150., &[Some(2), Some(3)]), 6.);
        assert_eq!(estimate_group_count(100., &[None]), 35.);
    }

    #[test]
    fn composite_ndv_and_like_selectivity_preserve_left_anti_coverage() {
        let like_expr = |pat: &str| Expr::ScalarFunction {
            func: ScalarFunc::Like,
            args: vec![goose_ir::col("p_name"), goose_ir::lit(pat)],
            data_type: goose_ir::DataType::Boolean,
        };
        assert_eq!(estimate_predicate_selectivity(&like_expr("%green%")), 0.20);
        assert_eq!(estimate_predicate_selectivity(&like_expr("exact")), 0.05);
        assert_eq!(estimate_predicate_selectivity(&like_expr("")), 0.05);
        assert_eq!(estimate_predicate_selectivity(&like_expr("%")), 0.95);
        // Anchored prefix patterns are strictly more selective than unanchored substring matches.
        let prefix_long = estimate_predicate_selectivity(&like_expr("Unknown%"));
        let prefix_med = estimate_predicate_selectivity(&like_expr("abc%"));
        let prefix_short = estimate_predicate_selectivity(&like_expr("a%"));
        assert!(prefix_long > 0.05 && prefix_long < prefix_med);
        assert!(prefix_med < prefix_short && prefix_short < 0.20);
        assert_eq!(
            estimate_predicate_selectivity(&Expr::ScalarFunction {
                func: ScalarFunc::Contains,
                args: vec![goose_ir::col("p_name"), goose_ir::lit("green")],
                data_type: goose_ir::DataType::Boolean,
            }),
            0.20
        );

        // Composite FK -> PK Inner join: lineitem (30M) x filtered partsupp (0.8M / 4M)
        // on (partkey: 1M/1M, suppkey: 50K/50K) uses composite PK domain 4M -> 6.0M.
        let lineitem = CardinalityEstimate {
            est_rows: 30_000_000.,
            base_rows: 30_000_000.,
        };
        let partsupp_filtered = CardinalityEstimate {
            est_rows: 800_000.,
            base_rows: 4_000_000.,
        };
        let inner = estimate_join_cardinality_with_ndvs(
            lineitem,
            partsupp_filtered,
            JoinType::Inner,
            2,
            &[
                (Some(1_000_000), Some(1_000_000)),
                (Some(50_000), Some(50_000)),
            ],
            None,
        );
        assert_eq!(inner.est_rows, 6_000_000.);

        // Composite LeftAnti join: store_sales (288M) LeftAnti store_returns (28.8M)
        // on (item: 204K, ticket: 24M/17M) must use max(comp_l, comp_r) = 288M for
        // coverage (10% returned => ~90% survive), not min = 28.8M (which would give 0).
        let store_sales = CardinalityEstimate {
            est_rows: 288_000_000.,
            base_rows: 288_000_000.,
        };
        let store_returns = CardinalityEstimate {
            est_rows: 28_800_000.,
            base_rows: 28_800_000.,
        };
        let anti = estimate_join_cardinality_with_ndvs(
            store_sales,
            store_returns,
            JoinType::LeftAnti,
            2,
            &[
                (Some(204_000), Some(204_000)),
                (Some(24_000_000), Some(17_000_000)),
            ],
            None,
        );
        assert_eq!(anti.est_rows, 259_200_000.);
    }

    #[test]
    fn small_table_broadcast_stays_cheaper_than_repartition_across_worker_widths() {
        let threshold = 16 * 1024 * 1024;
        // Tiny tables (e.g. 25-row nation ~850B joining 5-row region ~145B)
        // must remain broadcast even at wide worker counts.
        for workers in [2, 4, 8, 16, 64, 128] {
            let repart = repartition_exchange_cost(850 + 145, threshold, workers);
            let right_bcast =
                broadcast_exchange_cost(145, 850, Some(repart), threshold, workers).unwrap();
            let left_bcast =
                broadcast_exchange_cost(850, 145, Some(repart), threshold, workers).unwrap();
            assert!(
                right_bcast < left_bcast && right_bcast < repart,
                "workers={workers}: right={right_bcast} left={left_bcast} repart={repart}"
            );
        }
        // Co-located inputs (0 shuffle bytes) still prefer zero-exchange repartition.
        assert_eq!(repartition_exchange_cost(0, threshold, 8), 0);
        assert!(broadcast_exchange_cost(145, 850, Some(0), threshold, 8).unwrap() > 0);
        // Disabled broadcast keeps repartition overhead at zero.
        assert_eq!(repartition_exchange_cost(995, 0, 8), 995);
        assert!(broadcast_exchange_cost(145, 850, Some(995), 0, 8).is_none());
        // Multi-megabyte builds still choose hash repartition over broadcast.
        let big_repart = repartition_exchange_cost(5 * 1024 * 1024, threshold, 8);
        let big_bcast = broadcast_exchange_cost(
            2 * 1024 * 1024,
            3 * 1024 * 1024,
            Some(big_repart),
            threshold,
            8,
        );
        assert!(big_bcast.is_none_or(|b| big_repart < b));
    }

    #[test]
    fn effective_broadcast_threshold_scales_with_memory_pool_and_worker_width() {
        const MIB: u64 = 1024 * 1024;
        let cfg = 32 * MIB;

        // Zero stays disabled regardless of memory or cluster size.
        for workers in [1, 4, 16, 64] {
            assert_eq!(effective_broadcast_threshold(0, None, workers), 0);
            assert_eq!(effective_broadcast_threshold(0, Some(64 * MIB), workers), 0);
        }

        // Unbounded memory keeps full config up to 16 workers, then decays monotonically as
        // 1 / sqrt(workers / 16).
        let w4 = effective_broadcast_threshold(cfg, None, 4);
        let w16 = effective_broadcast_threshold(cfg, None, 16);
        let w32 = effective_broadcast_threshold(cfg, None, 32);
        let w64 = effective_broadcast_threshold(cfg, None, 64);
        let w128 = effective_broadcast_threshold(cfg, None, 128);
        let w256 = effective_broadcast_threshold(cfg, None, 256);
        assert_eq!(w4, cfg);
        assert_eq!(w16, cfg);
        assert!(w32 < w16 && w32 > 22 * MIB && w32 < 23 * MIB, "w32={w32}");
        assert_eq!(w64, 16 * MIB);
        assert!(
            w128 < w64 && w128 > 11 * MIB && w128 < 12 * MIB,
            "w128={w128}"
        );
        assert_eq!(w256, 8 * MIB);

        // Tight worker memory pool caps broadcast build below config_limit and decays above 16w.
        let mem64_w4 = effective_broadcast_threshold(cfg, Some(64 * MIB), 4);
        let mem64_w16 = effective_broadcast_threshold(cfg, Some(64 * MIB), 16);
        let mem64_w32 = effective_broadcast_threshold(cfg, Some(64 * MIB), 32);
        let mem64_w64 = effective_broadcast_threshold(cfg, Some(64 * MIB), 64);
        assert_eq!(mem64_w4, 8 * MIB);
        assert_eq!(mem64_w16, 8 * MIB);
        assert!(mem64_w32 < mem64_w16 && mem64_w32 > 5 * MIB);
        assert_eq!(mem64_w64, 4 * MIB);

        // Ample worker memory (4 GiB -> 512 MiB cap) does not alter the 32 MiB config limit.
        assert_eq!(
            effective_broadcast_threshold(cfg, Some(4 * 1024 * MIB), 4),
            cfg
        );
        assert_eq!(
            effective_broadcast_threshold(cfg, Some(4 * 1024 * MIB), 64),
            w64
        );
    }

    #[test]
    fn broadcast_cost_penalizes_n_copy_build_amplification_across_4_16_64_workers() {
        const MIB: u64 = 1024 * 1024;
        let cfg = 32 * MIB;

        // 16 MiB build vs 300 MiB probe:
        // - At 4 workers: 16 * 3 * 1.5 = 72 MiB << 316 MiB repartition -> broadcasts.
        // - At 16 workers: wire alone would be 240 MiB < 317 MiB, but N-copy build amplification
        //   pushes total cost to 360 MiB > 317 MiB -> switches to hash repartition.
        // - At 64 workers: dynamic threshold drops to 16 MiB, so a 20 MiB build is rejected even
        //   against a 10 GiB probe, while 16 MiB vs 300 MiB also loses by cost (1512 MiB > 317
        //   MiB).
        let build = 16 * MIB;
        let probe = 300 * MIB;

        let t4 = effective_broadcast_threshold(cfg, None, 4);
        let r4 = repartition_exchange_cost(build + probe, t4, 4);
        let b4 = broadcast_exchange_cost(build, probe, Some(r4), t4, 4).unwrap();
        assert_eq!(b4, build * 3 + (build * 3) / 2);
        assert!(b4 < r4, "4w should still broadcast: b4={b4}, r4={r4}");

        let t16 = effective_broadcast_threshold(cfg, None, 16);
        let r16 = repartition_exchange_cost(build + probe, t16, 16);
        let b16 = broadcast_exchange_cost(build, probe, Some(r16), t16, 16).unwrap();
        assert!(
            b16 > r16,
            "16w build amplification must beat wire-only estimate and prefer repartition: b16={b16}, r16={r16}"
        );

        let t64 = effective_broadcast_threshold(cfg, None, 64);
        let r64_huge = repartition_exchange_cost(20 * MIB + 10 * 1024 * MIB, t64, 64);
        assert!(
            broadcast_exchange_cost(20 * MIB, 10 * 1024 * MIB, Some(r64_huge), t64, 64).is_none(),
            "64w dynamic threshold ({t64}) must reject 20 MiB broadcast even against 10 GiB probe"
        );
    }

    #[test]
    fn filtered_superset_pk_dimension_uses_active_fk_domain() {
        let sales = CardinalityEstimate {
            est_rows: 288_000_000.,
            base_rows: 288_000_000.,
        };
        let date_filtered = CardinalityEstimate {
            est_rows: 365.,
            base_rows: 73_049.,
        };
        let date_unfiltered = CardinalityEstimate {
            est_rows: 73_049.,
            base_rows: 73_049.,
        };

        // 5-year fact (NDV 1,823) joining 200-year date_dim (NDV 73,049) filtered
        // to 1 year (365 rows) must divide by the active FK domain (1,823), not 73,049.
        let forward = estimate_join_cardinality_with_ndvs(
            sales,
            date_filtered,
            JoinType::Inner,
            1,
            &[(Some(1_823), Some(73_049))],
            None,
        );
        let expected_1yr = 288_000_000. * 365. / 1_823.;
        assert_eq!(forward.est_rows, expected_1yr);

        // Symmetric orientation (filtered PK dimension on the left).
        let reverse = estimate_join_cardinality_with_ndvs(
            date_filtered,
            sales,
            JoinType::Inner,
            1,
            &[(Some(73_049), Some(1_823))],
            None,
        );
        assert_eq!(reverse.est_rows, expected_1yr);

        // Semi-join coverage reflects the active domain (~20%, not ~0.5%).
        let semi = estimate_join_cardinality_with_ndvs(
            sales,
            date_filtered,
            JoinType::LeftSemi,
            1,
            &[(Some(1_823), Some(73_049))],
            None,
        );
        // Fact rows times the 365 / 1,823 active-domain coverage.
        assert_eq!(semi.est_rows, 288_000_000. * (365. / 1_823.));

        // Unfiltered PK dimension preserves full fact row count.
        let full = estimate_join_cardinality_with_ndvs(
            sales,
            date_unfiltered,
            JoinType::Inner,
            1,
            &[(Some(1_823), Some(73_049))],
            None,
        );
        assert_eq!(full.est_rows, 288_000_000.);

        // Equal-domain FK-PK join (orders x filtered customer) is unchanged.
        let orders = CardinalityEstimate {
            est_rows: 1_070_000.,
            base_rows: 7_500_000.,
        };
        let customer = CardinalityEstimate {
            est_rows: 300_000.,
            base_rows: 1_500_000.,
        };
        let eq_domain = estimate_join_cardinality_with_ndvs(
            orders,
            customer,
            JoinType::Inner,
            1,
            &[(Some(1_500_000), Some(1_500_000))],
            None,
        );
        assert_eq!(eq_domain.est_rows, 214_000.);
    }

    #[test]
    fn shared_cost_profile_and_exchange_strategy_contract() {
        let profile = CostProfile::default();
        assert_eq!(
            profile.reduction_weights(),
            goose_ir::stats::reduction::ReductionWeights::default()
        );

        let small_build = CostProfile::local_join_orientation_cost(10_000, 1_000.0, 100_000.0);
        let large_build = CostProfile::local_join_orientation_cost(1_000_000, 100_000.0, 1_000.0);
        assert!(small_build < large_build);

        let weights = profile.exchange_weights();
        let threshold = 16 * 1024 * 1024;
        let (strategy, cost) = weights.choose_join_exchange(
            JoinExchangeInputs {
                left_bytes: 200 * 1024 * 1024,
                right_bytes: 1024 * 1024,
                left_aligned: false,
                right_aligned: false,
                allow_left_broadcast: true,
                prefer_broadcast_on_tie: false,
            },
            threshold,
            4,
        );
        assert_eq!(strategy, ExchangeStrategy::BroadcastRight);
        assert!(cost > 0);

        let (left_strategy, _) = weights.choose_join_exchange(
            JoinExchangeInputs {
                left_bytes: 1024 * 1024,
                right_bytes: 200 * 1024 * 1024,
                left_aligned: false,
                right_aligned: false,
                allow_left_broadcast: true,
                prefer_broadcast_on_tie: false,
            },
            threshold,
            4,
        );
        assert_eq!(left_strategy, ExchangeStrategy::BroadcastLeft);

        let (no_left_strategy, _) = weights.choose_join_exchange(
            JoinExchangeInputs {
                left_bytes: 1024 * 1024,
                right_bytes: 200 * 1024 * 1024,
                left_aligned: false,
                right_aligned: false,
                allow_left_broadcast: false,
                prefer_broadcast_on_tie: false,
            },
            threshold,
            4,
        );
        assert_eq!(no_left_strategy, ExchangeStrategy::Repartition);

        let (aligned_strategy, aligned_cost) = weights.choose_join_exchange(
            JoinExchangeInputs {
                left_bytes: 200 * 1024 * 1024,
                right_bytes: 1024 * 1024,
                left_aligned: true,
                right_aligned: true,
                allow_left_broadcast: true,
                prefer_broadcast_on_tie: false,
            },
            threshold,
            4,
        );
        assert_eq!(aligned_strategy, ExchangeStrategy::Repartition);
        assert_eq!(aligned_cost, 0);

        let model = JoinCostModel::default();
        let local = model.estimate_step_cost(10_000.0, 1_000.0, 32, 2_000.0, 48, 0);
        let remote = model.estimate_step_cost(10_000.0, 1_000.0, 32, 2_000.0, 48, 65_536);
        assert!(remote > local);
    }

    #[test]
    fn strict_grouped_rows_and_partition_key_domain_semantics() {
        use std::collections::HashMap;

        struct StubStats;
        impl StatisticsProvider for StubStats {
            fn table_stats(&self, table: &str) -> Option<TableStatistics> {
                (table == "t").then_some(TableStatistics {
                    num_rows: Some(Estimate::Exact {
                        value: 10_000,
                        source: Provenance::Catalog,
                    }),
                    total_byte_size: None,
                })
            }

            fn column_stats(&self, table: &str, col: &str) -> Option<ColumnStatistics> {
                if table != "t" {
                    return None;
                }
                match col {
                    "k" => Some(ColumnStatistics {
                        distinct_count: Some(Estimate::Exact {
                            value: 50,
                            source: Provenance::Catalog,
                        }),
                        ..Default::default()
                    }),
                    "flag" => Some(ColumnStatistics {
                        distinct_count: Some(Estimate::Exact {
                            value: 10,
                            source: Provenance::Catalog,
                        }),
                        ..Default::default()
                    }),
                    _ => None,
                }
            }
        }

        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(next_column_id()),
            Field::new("unk", DataType::Int64, false).with_id(next_column_id()),
            Field::new("flag", DataType::Boolean, false).with_id(next_column_id()),
        ]);
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
        let k = col_ref(schema.field(0));
        let unk = col_ref(schema.field(1));
        let flag = col_ref(schema.field(2));
        let ctes = HashMap::new();

        // strict_grouped_rows: empty & constant -> 1; known NDV -> product; unknown key -> rows.
        assert_eq!(
            cardinality::strict_grouped_rows(&[], 1_000.0, |_| None),
            1.0
        );
        assert_eq!(
            cardinality::strict_grouped_rows(&[lit(7_i64)], 1_000.0, |_| None),
            1.0
        );
        assert_eq!(
            cardinality::strict_grouped_rows(std::slice::from_ref(&k), 1_000.0, |_| Some(50)),
            50.0
        );
        assert_eq!(
            cardinality::strict_grouped_rows(&[k.clone(), unk.clone()], 1_000.0, |e| {
                (e == &k).then_some(50)
            }),
            1_000.0
        );

        // partition_key_domain: measured NDV, sqrt(rows) fallback for non-Boolean, cap at 3 for
        // Boolean.
        assert_eq!(
            cardinality::partition_key_domain(&scan, &k, &DataType::Int64, &StubStats, &ctes),
            Some(50)
        );
        assert_eq!(
            cardinality::partition_key_domain(&scan, &unk, &DataType::Int64, &StubStats, &ctes),
            Some(100)
        );
        assert_eq!(
            cardinality::partition_key_domain(&scan, &flag, &DataType::Boolean, &StubStats, &ctes),
            Some(3)
        );
        assert!(cardinality::partition_keys_meet_ndv(
            [(&scan, &k, &schema)],
            50,
            &StubStats,
            &ctes
        ));
        assert!(!cardinality::partition_keys_meet_ndv(
            [(&scan, &flag, &schema)],
            10,
            &StubStats,
            &ctes
        ));
        assert_eq!(
            cardinality::equi_join_key_domain(&scan, &k, Some(&StubStats), &ctes),
            Some(50)
        );
    }
}
