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
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_ir::stats::*;
    use goose_ir::*;

    #[test]
    fn ndv_sources_survive_scan_costing() {
        struct Counts(Option<Estimate<u64>>);
        impl StatisticsProvider for Counts {
            fn table_stats(&self, _: &str) -> Option<TableStatistics> {
                Sampled(AtomicUsize::new(0)).table_stats("t")
            }
            fn column_stats(&self, _: &str, _: &str) -> Option<ColumnStatistics> {
                Some(ColumnStatistics {
                    distinct_count: self.0,
                    ..Default::default()
                })
            }
        }
        let spec = TableScanSpec::new(
            "t",
            Schema::new(vec![Field::new("k", DataType::Int64, false)]),
        );
        let pred = goose_ir::col("k").eq(lit(1i64));
        let source = |n| {
            scan_cardinality(
                &spec,
                std::slice::from_ref(&pred),
                Some(&Counts(n)),
                None,
                None,
            )
            .unwrap()
            .output
            .source()
        };
        let footer = Provenance::ParquetFooter;
        let theta = Provenance::IcebergTheta { snapshot: 7 };
        assert_eq!(source(None), Provenance::PredicateDefault);
        assert_eq!(
            source(Some(Estimate::Upper {
                limit: 8,
                source: footer
            })),
            Provenance::PredicateDefault
        );
        assert_eq!(
            source(Some(Estimate::Exact {
                value: 8,
                source: footer
            })),
            footer
        );
        assert_eq!(
            source(Some(Estimate::Sketch {
                point: 8,
                interval: None,
                source: theta
            })),
            theta
        );
    }

    /// Integer columns over `0..=99` whose joint predicates sample to 1%.
    struct Sampled(AtomicUsize);

    impl StatisticsProvider for Sampled {
        fn table_stats(&self, _: &str) -> Option<TableStatistics> {
            Some(TableStatistics {
                num_rows: Some(Estimate::Exact {
                    value: 1_000_000,
                    source: Provenance::Catalog,
                }),
                total_byte_size: None,
            })
        }

        fn column_stats(&self, _: &str, _: &str) -> Option<ColumnStatistics> {
            Some(ColumnStatistics {
                min_value: Some(ScalarValue::Int64(0)),
                max_value: Some(ScalarValue::Int64(99)),
                null_count: Some(0),
                nan_count: None,
                distinct_count: None,
            })
        }

        fn sampled_selectivity(&self, _: &str, _: &[Expr]) -> Option<f64> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Some(0.01)
        }
    }

    #[test]
    fn samples_only_predicates_that_marginals_cannot_price() {
        let a = Field::new("a", DataType::Int64, false).with_id(next_column_id());
        let b = Field::new("b", DataType::Int64, false).with_id(next_column_id());
        let spec = TableScanSpec::new("t", Schema::new(vec![a.clone(), b.clone()]));
        let equals = |field: &Field| binary(col_ref(field), BinaryOp::Eq, lit(3_i64));
        let stats = Sampled(AtomicUsize::new(0));
        let rows = |filters: &[Expr]| {
            scan_cardinality(&spec, filters, Some(&stats), None, None)
                .unwrap()
                .output
                .costing_value()
        };
        assert_eq!(rows(&[]), 1_000_000.0);
        assert_eq!(rows(&[equals(&a)]), 10_000.0);
        assert_eq!(stats.0.load(Ordering::Relaxed), 0);
        // Independence would price the pair at 1e-4; the sample measures them together.
        assert_eq!(rows(&[equals(&a), equals(&b)]), 10_000.0);
        assert_eq!(stats.0.load(Ordering::Relaxed), 1);
        assert_eq!(rows(&[equals(&a), equals(&b)]), 10_000.0);
        assert_eq!(stats.0.load(Ordering::Relaxed), 2);
    }
}
