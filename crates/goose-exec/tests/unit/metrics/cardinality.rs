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

use goose_exec::metrics::ExecutionProfile;
use goose_exec::metrics::ExecutionProfileNode;
use goose_exec::metrics::ProfileHashAggMode;
use goose_exec::metrics::ProfileOperatorKind;
use goose_exec::test_utils::ext::CardinalityProfileTestExt;
use goose_exec::test_utils::metrics::cardinality::*;
use goose_ir::LogicalPlan;
use goose_ir::StatisticsProvider;
use goose_ir::stats::Estimate;
#[test]
fn profiles_check_certificates_independently_of_point_errors() {
    use goose_ir::stats::Provenance;
    let profile = ExecutionProfile {
        root: Some(ExecutionProfileNode {
            kind: ProfileOperatorKind::Project,
            operator: "test".into(),
            metrics: goose_exec::metrics::MetricsSnapshot {
                rows_out: 5,
                ..Default::default()
            },
            rf_meta: Default::default(),
            children: Vec::new(),
        }),
        ..Default::default()
    };
    let render =
        |estimate| CardinalityProfile::with_result_rows(estimate).format_tree(&profile, true);
    let bound = render(Estimate::Upper {
        limit: 25.,
        source: Provenance::GroupDomain,
    });
    assert!(bound.contains("actual=5") && bound.contains("bound=25 within_bound=true"));
    assert!(bound.contains("max_q_error=unknown matched=0"));
    let capped = render(Estimate::Capped {
        point: 2.,
        point_source: Provenance::Logical,
        limit: 4.,
        limit_source: Provenance::GroupDomain,
    });
    assert!(capped.contains("estimated=2 actual=5 q_error=2.5"));
    assert!(capped.contains("bound=4 within_bound=false"));
    assert!(capped.contains("bound_violations=1"));
}

#[test]
fn early_grouping_changes_join_input_domain() {
    use goose_exec::metrics::ProfileOperatorKind as K;
    let mut domains = HashMap::new();
    let fact = output_domain(
        &mut domains,
        &(
            K::Scan {
                table_name: "fact".into(),
            },
            vec![],
        ),
    );
    let dimension = output_domain(
        &mut domains,
        &(
            K::Scan {
                table_name: "dimension".into(),
            },
            vec![],
        ),
    );
    let projected = output_domain(&mut domains, &(K::Project, vec![fact]));
    let grouped = output_domain(
        &mut domains,
        &(K::HashAgg(ProfileHashAggMode::Partial), vec![fact]),
    );
    assert_eq!(fact, projected);
    let join = output_domain(&mut domains, &(K::HashJoin, vec![fact, dimension]));
    assert_ne!(
        join,
        output_domain(&mut domains, &(K::HashJoin, vec![grouped, dimension]))
    );
}

#[test]
fn only_complete_pushdowns_to_an_unambiguous_scan_share_its_domain() {
    struct Stats;
    impl StatisticsProvider for Stats {
        fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
            None
        }
    }
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_ir::is_not_null;
    use goose_ir::is_null;
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let mut scan = TableScanSpec::new("t", schema.clone());
    let pushed = is_not_null(col("k"));
    scan.filters.push(pushed.clone());
    let filter = |predicate| LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(scan.clone())),
        predicate,
    };
    let full = filter(pushed.clone());
    assert_eq!(
        CardinalityProfile::new(&full, &Stats).pushed_filters_len(),
        1
    );
    let partial = filter(pushed.and(is_null(col("k"))));
    assert!(CardinalityProfile::new(&partial, &Stats).pushed_filters_len() == 0);
    let repeated = LogicalPlan::Union {
        inputs: vec![full, partial],
        schema,
    };
    assert!(CardinalityProfile::new(&repeated, &Stats).pushed_filters_len() == 0);
}

#[test]
fn zero_and_symmetric_errors() {
    assert_eq!(q_error(0., 0.), 1.);
    assert_eq!(q_error(0., 3.), 3.);
    assert_eq!(q_error(3., 0.), 3.);
    assert_eq!(q_error(10., 20.), q_error(20., 10.));
}

#[test]
fn worker_plan_ids_are_disjoint_and_sorted_by_exchange() {
    use goose_ir::PlanId;
    let node = |rows| ExecutionProfileNode {
        kind: ProfileOperatorKind::Values,
        operator: "Values".into(),
        metrics: goose_exec::metrics::MetricsSnapshot {
            plan_id: Some(PlanId::new(0)),
            rows_out: rows,
            ..Default::default()
        },
        rf_meta: Default::default(),
        children: Vec::new(),
    };
    let mut root = node(6);
    root.kind = ProfileOperatorKind::ExchangeSource { exchange_id: 17 };
    let mut profile = ExecutionProfile {
        root: Some(root),
        exchange_profiles: HashMap::from([(17, node(7)), (9, node(13))]),
        ..Default::default()
    };
    profile.index_exchange_profiles();
    profile.index_exchange_profiles();
    for (id, rows) in [(0, 6), (1, 13), (2, 7)] {
        assert_eq!(
            profile.operator(PlanId::new(id)).unwrap().metrics.rows_out,
            rows
        );
    }
    assert!(profile.operator(PlanId::new(3)).is_none());
}

#[test]
fn repeated_scan_estimates_follow_physical_ids_when_the_profile_is_reordered() {
    use goose_exec::PhysicalPlan;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::PlanId;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::display::ExplainFormat;
    use goose_ir::stats::Provenance;
    struct Stats;
    impl StatisticsProvider for Stats {
        fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
            Some(goose_ir::TableStatistics {
                num_rows: Some(Estimate::Exact {
                    value: 100,
                    source: Provenance::Logical,
                }),
                ..Default::default()
            })
        }
    }
    let schema = Schema::from_fields([Field::non_null("n", DataType::Int64)]).with_global_ids();
    let plain = TableScanSpec::new("t", schema.clone());
    let mut capped = plain.clone();
    capped.limit = Some(3);
    let logical = LogicalPlan::Union {
        inputs: vec![
            LogicalPlan::TableScan(capped.clone()),
            LogicalPlan::TableScan(plain.clone()),
        ],
        schema: schema.clone(),
    };
    let physical = PhysicalPlan::Union {
        inputs: vec![
            PhysicalPlan::Scan { spec: plain },
            PhysicalPlan::Scan { spec: capped },
        ],
        schema,
    };
    let scan = |id, rows| ExecutionProfileNode {
        kind: ProfileOperatorKind::Scan {
            table_name: "t".into(),
        },
        operator: format!("Scan {id}"),
        metrics: goose_exec::metrics::MetricsSnapshot {
            plan_id: Some(PlanId::new(id)),
            rows_out: rows,
            ..Default::default()
        },
        rf_meta: Default::default(),
        children: Vec::new(),
    };
    let profile = ExecutionProfile {
        root: Some(ExecutionProfileNode {
            kind: ProfileOperatorKind::Union,
            operator: "Union".into(),
            metrics: goose_exec::metrics::MetricsSnapshot {
                plan_id: Some(PlanId::new(0)),
                rows_out: 55,
                ..Default::default()
            },
            rf_meta: Default::default(),
            children: vec![scan(2, 5), scan(1, 50)],
        }),
        ..Default::default()
    };
    let pruning = physical.scan_pruning(&HashMap::new()).unwrap();
    let tree = CardinalityProfile::new(&logical, &Stats).explain_tree(
        &profile,
        false,
        ExplainFormat::Json,
        &pruning,
        |_, _| {},
    );
    let scans = &tree.children[0].children;
    // The capped source may produce a whole batch. Only the uncapped
    // occurrence is comparable to the logical table's 100 rows.
    let read = |i: usize, key: &str| {
        scans[i]
            .metrics
            .iter()
            .flatten()
            .find(|(k, _)| k == key)
            .map(|(_, v)| v.clone())
    };
    assert_eq!(read(0, "estimated"), None);
    assert_eq!(read(1, "estimated").as_deref(), Some("100"));
    assert_eq!(read(1, "q_error").as_deref(), Some("2"));
}
