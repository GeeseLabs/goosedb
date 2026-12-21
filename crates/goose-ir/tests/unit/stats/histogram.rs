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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::stats::ColumnHistogram;
use goose_ir::stats::ColumnStatistics;
use goose_ir::stats::InMemoryStatisticsProvider;
use goose_ir::stats::TableStatistics;
use goose_ir::stats::scan_cardinality;

fn eq_expr(field: &Field, v: ScalarValue) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(col_ref(field)),
        op: BinaryOp::Eq,
        right: Box::new(lit(v)),
        data_type: DataType::Boolean,
    }
}

fn ge_expr(field: &Field, v: ScalarValue) -> Expr {
    Expr::BinaryExpr {
        left: Box::new(col_ref(field)),
        op: BinaryOp::GtEq,
        right: Box::new(lit(v)),
        data_type: DataType::Boolean,
    }
}

#[test]
fn mcv_eliminates_heavy_skew_misestimation_for_hot_and_cold_keys() {
    // 10,000 rows: 8,000 rows have tenant='hot' (80%), 1,000 cold tenants have 2 rows each (0.02%).
    let mut values = Vec::with_capacity(10_000);
    for _ in 0..8_000 {
        values.push(ScalarValue::Utf8("hot".into()));
    }
    for i in 0..1_000 {
        let key = format!("cold_{i:04}");
        values.push(ScalarValue::Utf8(key.clone()));
        values.push(ScalarValue::Utf8(key));
    }

    let mut provider = InMemoryStatisticsProvider::new().with_sampling(10_000, 16, 32);
    provider.register_table("events", 10_000, [("tenant", values.as_slice())]);

    let hist = provider.column_histogram("events", "tenant").unwrap();
    assert!(
        hist.mcv_frequency(&ScalarValue::Utf8("hot".into()))
            .is_some_and(|f| (0.79..=0.81).contains(&f)),
        "expected hot MCV frequency ~0.80, got {:?}",
        hist.mcvs
    );

    let f = Field::new("tenant", DataType::Utf8, false).with_id(next_column_id());
    let spec = TableScanSpec::new("events", Schema::new(vec![f.clone()]));

    let hot_est = scan_cardinality(
        &spec,
        &[eq_expr(&f, ScalarValue::Utf8("hot".into()))],
        Some(&provider),
        None,
        None,
    )
    .unwrap()
    .cardinality()
    .est_rows;
    assert!(
        (7_900.0..=8_100.0).contains(&hot_est),
        "hot MCV equality must estimate ~8,000 rows, got {hot_est}"
    );

    let cold_est = scan_cardinality(
        &spec,
        &[eq_expr(&f, ScalarValue::Utf8("cold_0042".into()))],
        Some(&provider),
        None,
        None,
    )
    .unwrap()
    .cardinality()
    .est_rows;
    // Uniform without MCV would predict 10,000 / 1,001 ~= 10 rows; non-MCV mass predicts ~2 rows.
    assert!(
        (0.5..=5.0).contains(&cold_est),
        "cold non-MCV equality must distribute remaining 20% mass (~2 rows), got {cold_est}"
    );
}

#[test]
fn equi_depth_histogram_resists_single_1970_outlier_on_range_filter() {
    // 1 outlier at 1970-01-01 (Date32(0)), 9,999 rows uniformly in 2026 (Date32(20454..20818)).
    let mut values = Vec::with_capacity(10_000);
    values.push(ScalarValue::Date32(0));
    for i in 0..9_999 {
        values.push(ScalarValue::Date32(20_454 + (i % 365)));
    }

    let mut provider = InMemoryStatisticsProvider::new().with_sampling(10_000, 8, 32);
    provider.register_table("orders", 10_000, [("d", values.as_slice())]);

    let col_stats = provider.column_stats("orders", "d").unwrap();
    let f = Field::new("d", DataType::Date32, false).with_id(next_column_id());
    let spec = TableScanSpec::new("orders", Schema::new(vec![f.clone()]));
    let pred = ge_expr(&f, ScalarValue::Date32(20_454));

    // Baseline without histogram: uniform [0, 20818] predicts < 5% of rows!
    struct UniformOnly {
        table: TableStatistics,
        col: ColumnStatistics,
    }
    impl StatisticsProvider for UniformOnly {
        fn table_stats(&self, _: &str) -> Option<TableStatistics> {
            Some(self.table.clone())
        }
        fn column_stats(&self, _: &str, _: &str) -> Option<ColumnStatistics> {
            Some(self.col.clone())
        }
    }
    let uniform_provider = UniformOnly {
        table: provider.table_stats("orders").unwrap(),
        col: col_stats,
    };
    let uniform_rows = scan_cardinality(
        &spec,
        std::slice::from_ref(&pred),
        Some(&uniform_provider),
        None,
        None,
    )
    .unwrap()
    .cardinality()
    .est_rows;
    assert!(
        uniform_rows < 500.0,
        "uniform interpolation should severely underestimate due to 1970 outlier, got {uniform_rows}"
    );

    // With equi-depth histogram: predicts > 95% of 10,000 rows!
    let hist_rows = scan_cardinality(&spec, &[pred], Some(&provider), None, None)
        .unwrap()
        .cardinality()
        .est_rows;
    assert!(
        hist_rows > 9_500.0 && hist_rows <= 10_000.0,
        "equi-depth histogram must resist 1970 outlier and estimate >9,500 rows, got {hist_rows}"
    );
}

#[test]
fn histogram_sampling_bounds_work_and_avoids_mcv_bucket_double_counting() {
    // 25,000 rows exceeding DEFAULT_SAMPLE_ROWS (8,192), with NULLs, 2 hot MCVs, and a tail.
    let mut values = Vec::with_capacity(25_000);
    for i in 0..25_000 {
        if i % 10 == 0 {
            values.push(ScalarValue::Null(DataType::Int64));
        } else if i % 5 == 1 {
            values.push(ScalarValue::Int64(1));
        } else if i % 5 == 2 {
            values.push(ScalarValue::Int64(2));
        } else {
            values.push(ScalarValue::Int64(100 + (i % 500) as i64));
        }
    }

    let (stats, hist) = ColumnHistogram::from_sample(&values, 16, 16).unwrap();
    assert!(
        hist.sample_rows <= ColumnHistogram::DEFAULT_SAMPLE_ROWS as u64,
        "stride sampling must cap sample_rows <= {}, got {}",
        ColumnHistogram::DEFAULT_SAMPLE_ROWS,
        hist.sample_rows
    );
    assert!(
        stats
            .null_count
            .is_some_and(|n| (2_000..=3_000).contains(&n))
    );

    // Full-range mass (MCVs + buckets) must equal ordinary fraction (~0.90) with zero double
    // counting.
    let full_mass = hist
        .range_selectivity(
            &goose_ir::domain::DomainCut::Start,
            &goose_ir::domain::DomainCut::End,
        )
        .unwrap();
    assert!(
        (0.87..=0.93).contains(&full_mass),
        "full MCV + bucket mass must equal ~0.90 (excluding 10% NULLs), got {full_mass}"
    );
}
