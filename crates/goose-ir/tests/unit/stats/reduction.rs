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

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::reduction::JoinReduction;
use goose_ir::stats::reduction::ReductionInput;
use goose_ir::stats::reduction::ReductionWeights;
use goose_ir::stats::reduction::composite_key_ndv;
use goose_ir::stats::reduction::distinct_is_cheaper;
use goose_ir::stats::reduction::key_ndv;
use goose_ir::stats::reduction::surviving_groups;

fn grouped_fact(rows: f64, groups: f64) -> JoinReduction {
    JoinReduction {
        rows,
        groups,
        joined_rows: rows,
        reduced_joined_rows: groups,
        key_width: 8,
        final_width: 160,
        payload_width: 160,
        expanded_state_width: 0,
        regroups: true,
        keeps_join_keys: false,
        cached_dimension: false,
        memory_limit: None,
    }
}

fn is_cheaper(reduction: JoinReduction) -> bool {
    reduction.is_cheaper(ReductionWeights::default())
}

#[test]
fn grouping_before_a_join_must_save_more_than_it_repeats() {
    // Attributes of the dimension repeat per fact row until the join output is grouped.
    let attributes = grouped_fact(600_000.0, 200_000.0);
    assert!(is_cheaper(attributes));

    // Wide dimension payload and wide final keys still pay for grouping on a narrow join key
    // even when the join key is kept in GROUP BY (avoiding full-row materialization & hashing).
    let wide_kept_key = JoinReduction {
        keeps_join_keys: true,
        ..attributes
    };
    assert!(is_cheaper(wide_kept_key));

    // A narrow cached micro-dimension (<= 1,024 rows) with narrow keys does not pay for
    // building an extra pre-aggregation hash table.
    let narrow_cached = JoinReduction {
        final_width: 8,
        payload_width: 8,
        cached_dimension: true,
        ..wide_kept_key
    };
    assert!(!is_cheaper(narrow_cached));

    // High-reduction grouping before a cached micro-dimension with wider output strings
    // (e.g. store_sales -> store) still wins by shrinking payload copies and final key hashing.
    let high_reduction_cached = JoinReduction {
        rows: 4_800_000.0,
        groups: 402.0,
        joined_rows: 4_800_000.0,
        reduced_joined_rows: 402.0,
        final_width: 24,
        payload_width: 24,
        cached_dimension: true,
        ..wide_kept_key
    };
    assert!(is_cheaper(high_reduction_cached));

    // Without a second aggregate in the stage the same grouping only moves below the join.
    assert!(is_cheaper(JoinReduction {
        regroups: false,
        ..wide_kept_key
    }));
    // Fan-out multiplies the rows that reach the final aggregate.
    assert!(is_cheaper(JoinReduction {
        joined_rows: 6_000_000.0,
        reduced_joined_rows: 2_000_000.0,
        ..narrow_cached
    }));

    // An extra table that spills costs more than the probes it saves.
    assert!(!is_cheaper(JoinReduction {
        rows: 600_000.0,
        groups: 200_000.0,
        joined_rows: 600_000.0,
        reduced_joined_rows: 200_000.0,
        final_width: 8,
        payload_width: 8,
        memory_limit: Some(1 << 20),
        ..wide_kept_key
    }));
    assert!(is_cheaper(JoinReduction {
        rows: 6_000_000.0,
        joined_rows: 6_000_000.0,
        final_width: 8,
        payload_width: 8,
        ..wide_kept_key
    }));

    assert!(!is_cheaper(grouped_fact(600_000.0, 580_000.0)));
}

#[test]
fn distinct_and_filtered_group_estimates() {
    assert!(distinct_is_cheaper(1_000.0, 900.0, 8, 200));
    assert!(!distinct_is_cheaper(1_000.0, 1_000.0, 8, 200));
    assert!(!distinct_is_cheaper(1_000.0, 500.0, 200, 200));
    // Unfiltered inputs keep every group. One row per group survives like its row.
    assert_eq!(surviving_groups(10.0, 100.0, 100.0), 10.0);
    assert_eq!(surviving_groups(100.0, 10.0, 100.0), 100.0);
    let half = surviving_groups(50.0, 50.0, 100.0);
    assert!(
        half.to_bits().abs_diff(37.5_f64.to_bits()) <= 2,
        "expected 37.5 within 2 ULPs, got {half}"
    );
}

struct Domains;

impl StatisticsProvider for Domains {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: 10 * self.column_distinct_count(table, "id")?,
                source: Provenance::Catalog,
            }),
            ..Default::default()
        })
    }

    fn column_distinct_count(&self, table: &str, column: &str) -> Option<u64> {
        match (table, column) {
            ("big_fact", "id") => Some(100_000),
            ("small_dim", "id") => Some(100),
            _ => None,
        }
    }
}

#[test]
fn same_named_join_keys_keep_their_domains_through_filters_and_aliases() {
    let scan = |table| {
        let field = Field::non_null("id", DataType::Int64).with_id(next_column_id());
        LogicalPlan::TableScan(TableScanSpec::new(table, Schema::new(vec![field])))
    };
    let fact = scan("big_fact");
    let dim = scan("small_dim");
    let schema = fact.schema().merge(&dim.schema());
    let (f, d) = (schema.field(0), schema.field(1));
    let join = LogicalPlan::Join {
        left: Box::new(fact),
        right: Box::new(dim),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: Some(col_ref(f).eq(col_ref(d))),
        schema: schema.clone(),
    };
    for (field, ndv) in [(f, 100_000), (d, 100)] {
        assert_eq!(key_ndv(&join, field.id, &Domains), Some(ndv));
        assert_eq!(composite_key_ndv(&join, field.id, &Domains), Some(ndv));
    }
    assert_eq!(join.bare_column(&col("id")), None);
    assert_eq!(key_ndv(&join, ColumnId::UNBOUND, &Domains), None);
    assert_eq!(key_ndv(&join, next_column_id(), &Domains), None);

    let filtered = LogicalPlan::Filter {
        input: Box::new(join),
        predicate: col_ref(d).eq(lit(1_i64)).or(lit(2_i64).eq(col_ref(d))),
    };
    let aliases = Schema::new(vec![Field::non_null("alias", DataType::Int64); 2]).with_global_ids();
    let project = LogicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![col_ref(d), col_ref(f)],
        schema: aliases.clone(),
    };
    assert_eq!(key_ndv(&project, aliases.field(0).id, &Domains), Some(2));
    assert_eq!(
        key_ndv(&project, aliases.field(1).id, &Domains),
        Some(100_000)
    );
    assert_eq!(key_ndv(&project, f.id, &Domains), None);

    let union = LogicalPlan::Union {
        inputs: vec![project.clone(), project],
        schema: aliases.with_global_ids(),
    };
    let output = union.schema();
    assert_eq!(key_ndv(&union, output.field(0).id, &Domains), Some(4));
    assert_eq!(key_ndv(&union, output.field(1).id, &Domains), Some(200_000));
}
