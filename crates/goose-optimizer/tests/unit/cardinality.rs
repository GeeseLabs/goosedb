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

use std::collections::HashMap;

use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_optimizer::test_utils::cardinality::*;

fn foreign_key_estimate(
    fact: (&LogicalPlan, &Expr, CardinalityEstimate),
    dimension: (&LogicalPlan, &Expr, CardinalityEstimate),
    uniform: f64,
    stats: &dyn StatisticsProvider,
) -> Option<f64> {
    let scopes = HashMap::new();
    goose_ir::stats::cardinality::foreign_key_overlap(
        fact.2,
        dimension.2,
        key_ndv_expr_with_ctes(fact.0, fact.1, stats, &scopes)?,
        key_ndv_expr_with_ctes(dimension.0, dimension.1, stats, &scopes)?,
        uniform,
    )
}

use goose_optimizer::test_utils::MockStats;
#[test]
fn groups_from_a_join_are_bounded_by_the_source_domain_and_padding() {
    use goose_ir::TableStatistics;
    use goose_ir::col_ref;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    struct Inputs(Option<u64>);
    impl StatisticsProvider for Inputs {
        fn table_stats(&self, table: &str) -> Option<TableStatistics> {
            use goose_ir::stats::Estimate;
            use goose_ir::stats::Provenance;
            let count = match (table, self.0) {
                ("labels", Some(limit)) => Estimate::Upper {
                    limit,
                    source: Provenance::Catalog,
                },
                _ => Estimate::Point {
                    value: if table == "labels" { 25 } else { 1_000_000 },
                    source: Provenance::Catalog,
                },
            };
            Some(TableStatistics {
                num_rows: Some(count),
                total_byte_size: None,
            })
        }
        fn column_distinct_count(&self, _: &str, _: &str) -> Option<u64> {
            None
        }
    }
    let grouped = |kind, bound| {
        let labels = scan("labels", &["label_key", "label"]);
        let events = scan("events", &["event_key"]);
        let key = col_ref(labels.schema_ref().field(1));
        let on = vec![(
            col_ref(events.schema_ref().field(0)),
            col_ref(labels.schema_ref().field(0)),
        )];
        let input = join(events, labels, kind, on, None);
        let plan = LogicalPlan::Aggregate {
            schema: Schema::new(vec![key.to_field(&input.schema()).unwrap()]),
            input: Box::new(input),
            group_exprs: vec![key],
            grouping_sets: vec![],
            aggr_exprs: vec![],
            default_groups: vec![],
        };
        let counts = goose_ir::stats::cardinality::profile_cardinalities(&plan, &Inputs(bound));
        counts.get(&plan).unwrap().output
    };
    use goose_ir::stats::Estimate;
    use goose_ir::stats::Provenance;
    assert_eq!(
        grouped(JoinType::Inner, Some(25)),
        Estimate::Upper {
            limit: 25.,
            source: Provenance::GroupDomain
        }
    );
    assert_eq!(
        grouped(JoinType::Left, Some(25)),
        Estimate::Upper {
            limit: 26.,
            source: Provenance::GroupDomain
        }
    );
    assert!(grouped(JoinType::Inner, None).costing_value() > 25.);
}

#[test]
fn group_certificates_follow_scan_occurrences_and_exclude_unnest_elements() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::col_ref;
    use goose_ir::lit;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    fn grouping(
        input: LogicalPlan,
        keys: Vec<Expr>,
        stats: &MockStats,
    ) -> goose_ir::stats::Estimate<f64> {
        let schema = Schema::new(
            keys.iter()
                .map(|key| key.to_field(&input.schema()).unwrap())
                .collect(),
        );
        let plan = LogicalPlan::Aggregate {
            input: Box::new(input),
            group_exprs: keys,
            grouping_sets: vec![],
            aggr_exprs: vec![],
            default_groups: vec![],
            schema,
        };
        let counts = goose_ir::stats::cardinality::profile_cardinalities(&plan, stats);
        counts.get(&plan).unwrap().output
    }
    let stats = MockStats::rows([("t", 25)]).with_ndvs(vec![("t", "a", 2), ("t", "b", 3)]);
    let table = scan("t", &["a", "b"]);
    let keys: Vec<_> = table.schema_ref().fields.iter().map(col_ref).collect();
    let estimate = grouping(table.clone(), keys.clone(), &stats);
    assert_eq!(estimate.upper_bound(), Some(25.));
    assert!(estimate.point().unwrap() < 25.);
    let other = scan("t", &["other"]);
    let other_key = col_ref(other.schema_ref().field(0));
    let pair = join(table, other, JoinType::Cross, vec![], None);
    assert_eq!(
        grouping(pair, vec![keys[0].clone(), other_key], &stats).upper_bound(),
        Some(625.)
    );

    let array = Field::new("arr", DataType::Variant, true).with_id(goose_ir::next_column_id());
    let element = Field::new("elem", DataType::Variant, true).with_id(goose_ir::next_column_id());
    let input = LogicalPlan::TableScan(TableScanSpec::new(
        "arrays",
        Schema::new(vec![array.clone()]),
    ));
    let stats = MockStats::rows([("arrays", 1)]);
    for outer_on in [None, Some(lit(true))] {
        let unnest = LogicalPlan::Unnest {
            mode: goose_ir::UnnestMode::Unnest,
            input: Box::new(input.clone()),
            exprs: vec![col_ref(&array)],
            fields: vec![element.clone()],
            outer_on,
        };
        assert_eq!(
            grouping(unnest.clone(), vec![col_ref(&element)], &stats).upper_bound(),
            None
        );
        assert_eq!(
            grouping(unnest, vec![col_ref(&array)], &stats).upper_bound(),
            Some(1.)
        );
    }
}

#[test]
fn bounded_stats_apply_to_stacked_scan_filters_and_projected_cte_columns() {
    use goose_ir::CteDef;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_ir::col_ref;
    use goose_ir::lit;
    let stats = MockStats {
        column: Some((
            "origin",
            "k",
            goose_ir::stats::ColumnStatistics {
                min_value: Some(ScalarValue::Int64(0)),
                max_value: Some(ScalarValue::Int64(99)),
                null_count: Some(0),
                nan_count: None,
                distinct_count: Some(goose_ir::stats::Estimate::Exact {
                    value: 100,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
            },
        )),
        ..MockStats::rows([("origin", 100)])
    };

    let key = Field::new("k", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let schema = Schema::new(vec![key.clone()]);
    let scan = || LogicalPlan::TableScan(TableScanSpec::new("origin", schema.clone()));
    let filter = |input, predicate| LogicalPlan::Filter {
        input: Box::new(input),
        predicate,
    };
    let combined = filter(
        filter(scan(), col_ref(&key).gte(lit(20_i64))),
        col_ref(&key).lt(lit(30_i64)),
    );
    assert_eq!(estimate_cardinality(&combined, Some(&stats)).est_rows, 10.0);
    let partial = MockStats {
        column: stats.column.clone(),
        ..Default::default()
    };
    let evidence = |plan: &LogicalPlan| {
        goose_ir::stats::cardinality::estimate_with_evidence(
            plan,
            Some(&partial),
            &HashMap::new(),
            |_| None,
        )
    };
    use goose_ir::stats::Provenance;
    assert_eq!(
        evidence(&combined).output.source(),
        Provenance::MixedDefault
    );
    let aggregate = LogicalPlan::distinct(combined.clone());
    assert!(evidence(&aggregate).uses_default());
    let missing = LogicalPlan::CteRef {
        id: 99,
        schema: schema.clone(),
    };
    assert_eq!(evidence(&missing).output.source(), Provenance::DefaultBase);
    let cte = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 99,
            plan: aggregate,
        }],
        body: Box::new(missing),
    };
    assert_eq!(evidence(&cte).output.source(), Provenance::MixedDefault);
    let impossible = filter(combined, col_ref(&key).gt(lit(100_i64)));
    assert_eq!(
        estimate_cardinality(&impossible, Some(&stats)).est_rows,
        1.0
    );

    let mut in_scan = TableScanSpec::new("origin", schema.clone());
    in_scan.filters.push(Expr::InList {
        expr: Box::new(col_ref(&key)),
        list: vec![lit(10_i64), lit(20_i64)],
        negated: false,
    });
    let in_scan = LogicalPlan::TableScan(in_scan);
    let redundant = filter(
        in_scan.clone(),
        col_ref(&key)
            .gte(lit(10_i64))
            .and(col_ref(&key).lte(lit(20_i64))),
    );
    assert_eq!(
        estimate_cardinality(&redundant, Some(&stats)),
        estimate_cardinality(&in_scan, Some(&stats))
    );

    let projected_key =
        Field::new("renamed", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let projected_schema = Schema::new(vec![projected_key.clone()]);
    let project = LogicalPlan::Project {
        input: Box::new(scan()),
        exprs: vec![col_ref(&key)],
        schema: projected_schema.clone(),
    };
    let stacked = filter(
        filter(project.clone(), col_ref(&projected_key).gte(lit(20_i64))),
        col_ref(&projected_key).lt(lit(30_i64)),
    );
    assert_eq!(estimate_cardinality(&stacked, Some(&stats)).est_rows, 10.0);
    let impossible = filter(stacked, col_ref(&projected_key).lt(lit(20_i64)));
    assert_eq!(
        estimate_cardinality(&impossible, Some(&stats)).est_rows,
        1.0
    );
    let cte = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: false,
            id: 1,
            plan: project,
        }],
        body: Box::new(filter(
            filter(
                LogicalPlan::CteRef {
                    id: 1,
                    schema: projected_schema,
                },
                col_ref(&projected_key).gte(lit(20_i64)),
            ),
            col_ref(&projected_key).lt(lit(25_i64)),
        )),
    };
    assert_eq!(estimate_cardinality(&cte, Some(&stats)).est_rows, 5.0);
}

fn key_domains() -> MockStats {
    MockStats::rows([("left", 1000), ("right", 1000)])
        .with_ndvs([("left", "k", 10), ("right", "k", 20)])
}

#[test]
fn column_origin_decays_ndv_across_range_filter_on_key() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::col_ref;
    use goose_ir::lit;

    let key = Field::new("k", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let other = Field::new("v", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let schema = Schema::new(vec![key.clone(), other.clone()]);
    let expr = col_ref(&key);
    let mut scan = TableScanSpec::new("left", schema);
    let predicate = expr.clone().gte(lit(2i64));
    scan.filters.push(predicate.clone());
    let scan = LogicalPlan::TableScan(scan);
    let unrelated = LogicalPlan::Filter {
        input: Box::new(scan.clone()),
        predicate: col_ref(&other).gte(lit(2i64)),
    };
    let related = LogicalPlan::Filter {
        input: Box::new(unrelated.clone()),
        predicate,
    };
    let definitions = HashMap::new();
    let scan_ndv = key_ndv_expr_with_ctes(&scan, &expr, &key_domains(), &definitions).unwrap();
    let unrelated_ndv =
        key_ndv_expr_with_ctes(&unrelated, &expr, &key_domains(), &definitions).unwrap();
    let related_ndv =
        key_ndv_expr_with_ctes(&related, &expr, &key_domains(), &definitions).unwrap();
    // Range filters decay the base NDV (10) via Cardenas/Yao rather than dropping it to None.
    assert!((1..10).contains(&scan_ndv), "scan_ndv={scan_ndv}");
    assert_eq!(unrelated_ndv, scan_ndv);
    assert!(
        (1..=scan_ndv).contains(&related_ndv),
        "related_ndv={related_ndv}, scan_ndv={scan_ndv}"
    );
}

#[test]
fn distinct_aggregate_and_join_resolve_cte_key_domains() {
    use goose_ir::CteDef;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::col_ref;

    let left_key = Field::new("k", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let right_key = Field::new("k", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let left_schema = Schema::new(vec![left_key.clone()]);
    let right_schema = Schema::new(vec![right_key.clone()]);
    let left = || {
        Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: left_schema.clone(),
        })
    };
    let right = || {
        Box::new(LogicalPlan::CteRef {
            id: 2,
            schema: right_schema.clone(),
        })
    };
    let estimate = |body| {
        estimate_cardinality(
            &LogicalPlan::WithCtes {
                ctes: vec![
                    CteDef {
                        materialized: false,
                        id: 1,
                        plan: LogicalPlan::TableScan(TableScanSpec::new(
                            "left",
                            left_schema.clone(),
                        )),
                    },
                    CteDef {
                        materialized: false,
                        id: 2,
                        plan: LogicalPlan::TableScan(TableScanSpec::new(
                            "right",
                            right_schema.clone(),
                        )),
                    },
                ],
                body: Box::new(body),
            },
            Some(&key_domains()),
        )
        .est_rows
    };
    assert_eq!(estimate(LogicalPlan::distinct(*left())), 10.0);
    assert_eq!(
        estimate(LogicalPlan::Aggregate {
            input: left(),
            group_exprs: vec![col_ref(&left_key)],
            grouping_sets: Vec::new(),
            aggr_exprs: Vec::new(),
            default_groups: Vec::new(),
            schema: left_schema.clone(),
        }),
        10.0
    );
    assert_eq!(
        estimate(LogicalPlan::Join {
            left: left(),
            right: right(),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col_ref(&left_key).eq(col_ref(&right_key))),
            schema: Schema::new(vec![left_key.clone(), right_key.clone()]),
        }),
        50_000.0
    );
}

#[test]
fn leaf_estimates_follow_external_cte_definitions_and_nested_aliases() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::col_ref;

    let raw = Field::new("k", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let output = Field::new("renamed", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let schema = Schema::new(vec![output]);
    let definition = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "left",
            Schema::new(vec![raw.clone()]),
        ))),
        exprs: vec![col_ref(&raw)],
        schema: schema.clone(),
    };
    let leaf = LogicalPlan::distinct(LogicalPlan::CteRef { id: 1, schema });
    let estimates = HashMap::from([(1, estimate_cardinality(&definition, Some(&key_domains())))]);
    let definitions = HashMap::from([(1, definition)]);
    assert_eq!(
        estimate_cardinality_with_ctes(&leaf, Some(&key_domains()), &estimates, |id| {
            definitions.get(&id)
        })
        .est_rows,
        10.0
    );
}

#[test]
fn union_estimates_sum_branch_cardinalities() {
    let values = |n| LogicalPlan::Values {
        rows: vec![vec![]; n],
        schema: Schema::empty(),
    };
    let plan = LogicalPlan::Union {
        inputs: vec![values(80), values(10), values(30)],
        schema: Schema::empty(),
    };
    assert_eq!(
        estimate_cardinality(&plan, None),
        CardinalityEstimate {
            est_rows: 120.,
            base_rows: 120.
        }
    );
}
#[test]
fn foreign_key_overlap_requires_filtered_key_and_bounds_the_fact() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::TableScanSpec;
    let stats = MockStats::default().with_ndvs([
        ("fact", "k", 100),
        ("unique", "k", 10_000),
        ("nonunique", "k", 500),
    ]);
    let scan = |t| {
        LogicalPlan::TableScan(TableScanSpec::new(
            t,
            Schema::new(vec![
                Field::new("k", DataType::Int64, false).with_id(goose_ir::next_column_id()),
            ]),
        ))
    };
    let (f, d, n) = (scan("fact"), scan("unique"), scan("nonunique"));
    let fk = goose_ir::col_ref(f.schema().field(0));
    let dk = goose_ir::col_ref(d.schema().field(0));
    let nk = goose_ir::col_ref(n.schema().field(0));
    let fact = (
        &f,
        &fk,
        CardinalityEstimate {
            base_rows: 1_000_000.,
            est_rows: 400_000.,
        },
    );
    let dim = CardinalityEstimate {
        base_rows: 10_000.,
        est_rows: 10.,
    };
    assert_eq!(
        foreign_key_estimate(fact, (&d, &dk, dim), 400., &stats),
        Some(4_000.)
    );
    assert!(foreign_key_estimate(fact, (&n, &nk, dim), 400., &stats).is_none());
    assert!(
        foreign_key_estimate(
            fact,
            (
                &d,
                &dk,
                CardinalityEstimate {
                    est_rows: 10_000.,
                    ..dim
                }
            ),
            400_000.,
            &stats
        )
        .is_none()
    );
}

#[test]
fn broad_semi_keys_preserve_fact_probe_and_narrow_keys_still_discount() {
    let left = CardinalityEstimate {
        est_rows: 800_000.,
        base_rows: 2_000_000.,
    };
    let estimate = |n| {
        goose_ir::stats::estimate_join_cardinality_with_ndvs(
            left,
            CardinalityEstimate {
                est_rows: n,
                base_rows: 4_000_000.,
            },
            JoinType::LeftSemi,
            1,
            &[],
            None,
        )
    };
    assert!(estimate(40_000.).est_rows > 600_000.);
    assert!(estimate(1.).est_rows < 1_000.);
    assert_eq!(estimate(40_000.).base_rows, left.base_rows);
}
