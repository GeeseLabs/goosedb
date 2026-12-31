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

use goose_ir::ColumnStatistics;
use goose_ir::TableStatistics;

use super::*;

struct Bounds;

impl goose_ir::StatisticsProvider for Bounds {
    fn table_stats(&self, _: &str) -> Option<TableStatistics> {
        Some(TableStatistics {
            num_rows: Some(goose_ir::stats::Estimate::Exact {
                value: 1000,
                source: goose_ir::stats::Provenance::Catalog,
            }),
            total_byte_size: None,
        })
    }

    fn column_stats(&self, _: &str, column: &str) -> Option<ColumnStatistics> {
        (column == "key").then_some(ColumnStatistics {
            min_value: Some(ScalarValue::Int64(0)),
            max_value: Some(ScalarValue::Int64(99)),
            null_count: Some(100),
            nan_count: None,
            distinct_count: Some(goose_ir::stats::Estimate::Exact {
                value: 100,
                source: goose_ir::stats::Provenance::Catalog,
            }),
        })
    }
}

#[test]
fn projected_scan_width_matches_join_reorder_and_keeps_cold_admission_separate() {
    let schema = Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, true),
        Field::new("doc", DataType::Variant, true),
    ]);
    let mut scan = TableScanSpec::new("fixture", schema);
    let catalog = HashMap::new();
    let sizes = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
    for (projection, admission) in [(vec![], 1), (vec![0], 8), (vec![2, 0, 1], 1032)] {
        scan.projection = Some(projection);
        let size = sizes.scan(&scan, &[]);
        let width = scan.projected_schema().nominal_row_bytes();
        assert_eq!(
            size.est_bytes,
            goose_ir::stats::estimated_bytes(1000., width)
        );
        assert_eq!(size.broadcast_bytes, 1000 * admission);
    }
}

#[test]
fn movement_and_optimizer_agree_on_offset_and_zero_fetch() {
    let key = Schema::new(vec![Field::new("key", DataType::Int64, false)]);
    let input = LogicalPlan::TableScan(TableScanSpec::new("fixture", key));
    let catalog = HashMap::new();
    let mut sizes = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
    for (skip, fetch, expected) in [(990, Some(20), 10.), (1001, None, 0.), (0, Some(0), 0.)] {
        let plan = LogicalPlan::Limit {
            input: Box::new(input.clone()),
            skip,
            fetch,
        };
        let size = sizes.size(&plan);
        assert_eq!(size.est_rows, expected);
        assert_eq!(
            size.cardinality(),
            rows::estimate_cardinality(&plan, Some(&Bounds))
        );
        assert_eq!(size.est_bytes, expected as u64 * 8);
        let physical = PhysicalPlan::Limit {
            input: Box::new(PhysicalPlan::CteRef {
                id: 1,
                schema: input.schema(),
                partitioning: None,
            }),
            skip,
            fetch,
        };
        assert_eq!(
            cardinality::filter_rows(&physical, &catalog, &HashMap::from([(1, 1000.0)])),
            Some(expected)
        );
    }
}

#[test]
fn sizing_a_shadowed_cte_restores_the_enclosing_estimate() {
    let schema = Schema::new(Vec::new());
    let relation = |one| {
        if one {
            LogicalPlan::one_row()
        } else {
            LogicalPlan::empty(schema.clone())
        }
    };
    let reference = LogicalPlan::CteRef {
        id: 1,
        schema: schema.clone(),
    };
    let catalog = HashMap::new();
    let mut sizes = PlanSizer::new(&catalog);
    sizes.record_cte(1, &relation(true));
    let inner = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            materialized: false,
            id: 1,
            plan: relation(false),
        }],
        body: Box::new(reference.clone()),
    };
    assert_eq!(sizes.size(&inner).est_rows, 0.0);
    assert_eq!(sizes.size(&reference).est_rows, 1.0);
}

#[test]
fn optional_fanout_prices_the_partial_group_domain() {
    let key = Field::new("key", DataType::Int64, false).with_id(goose_ir::next_column_id());
    let schema = Schema::new(vec![key.clone()]);
    let input = LogicalPlan::TableScan(TableScanSpec::new("fixture", schema.clone()));
    let grouped = LogicalPlan::Aggregate {
        input: Box::new(input.clone()),
        group_exprs: vec![goose_ir::col_ref(&key)],
        grouping_sets: Vec::new(),
        aggr_exprs: Vec::new(),
        default_groups: Vec::new(),
        schema,
    };
    let catalog = HashMap::new();
    let movement =
        |plan| FanoutEstimate::new(plan, &catalog, Some(&Bounds), &ExecutionConfig::default());
    assert_eq!(movement(&input).transfer_cost(4, 2, 8), 0);
    assert_eq!(movement(&grouped).transfer_cost(1, 2, 2), 0);
    // At most 100 groups per worker, each carrying its 8-byte key.
    assert_eq!(
        movement(&grouped).transfer_cost(4, 2, 8),
        100 * 8 * 3 + 100 * 8 * 3 / 4
    );
    let sorted = LogicalPlan::Sort {
        input: Box::new(input.clone()),
        exprs: vec![],
    };
    assert_eq!(
        movement(&sorted).transfer_cost(4, 2, 8),
        movement(&sorted).transfer_cost(4, 2, 2)
    );
}

#[test]
fn distributed_hash_scatter_prices_the_hashes_of_locally_owned_rows() {
    let volume = |broadcast: Option<u64>| {
        fanout(vec![ExchangeVolume::Join {
            repartition: 1600,
            hash_rows: 100,
            broadcast: [broadcast.map(|build| (build, 1600 - build)), None],
        }])
    };
    let hash = volume(None);
    assert_eq!(hash.transfer_cost(1, 2, 2), 0);
    assert_eq!(hash.transfer_cost(2, 2, 4), 800 + (800 + 1200) / 2);
    assert_eq!(hash.transfer_cost(4, 2, 8), 1200 + (1200 + 1200) / 4);
    assert_eq!(volume(Some(100)).transfer_cost(4, 2, 8), 300 + 300 / 4);
}

#[test]
fn projected_alias_uses_the_width_of_its_source_column() {
    let schema = Schema::new(vec![
        Field::new("narrow", DataType::Utf8, false),
        Field::new("wide", DataType::Utf8, false),
    ])
    .with_global_ids();
    let narrow = goose_ir::col_ref(schema.field(0));
    let batch = goose_vector::RowVector::new(
        Arc::new(schema.clone()),
        [3, 1000]
            .map(|width| {
                goose_vector::Vector::from_scalars(
                    &DataType::Utf8,
                    &[ScalarValue::Utf8("x".repeat(width))],
                )
                .unwrap()
            })
            .into(),
    )
    .unwrap();
    let table = goose_vector::MemoryTableSource::new("t", schema.clone(), vec![batch]);
    let bytes = table.estimated_decoded_column_bytes(0).unwrap();
    assert!(bytes < table.estimated_decoded_column_bytes(1).unwrap());
    let catalog = HashMap::from([("t".into(), Arc::new(table) as Arc<dyn TableSource>)]);
    let mut sizer = PlanSizer::new(&catalog);
    let plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", schema))),
        exprs: vec![narrow],
        schema: Schema::new(vec![Field::new("result", DataType::Utf8, false)]).with_global_ids(),
    };
    assert_eq!(sizer.size(&plan).broadcast_bytes, bytes);
}

#[test]
fn scan_sizes_ignore_implied_bounds_in_an_and_expression() {
    let key = Field::new("key", DataType::Int64, true);
    let field = goose_ir::col_ref(&key);
    let mut scan = TableScanSpec::new("fixture", Schema::new(vec![key]));
    scan.filters.push(Expr::InList {
        expr: Box::new(field.clone()),
        list: vec![goose_ir::lit(10_i64), goose_ir::lit(20_i64)],
        negated: false,
    });
    let scan = LogicalPlan::TableScan(scan);
    let redundant = LogicalPlan::Filter {
        input: Box::new(scan.clone()),
        predicate: field
            .clone()
            .gte(goose_ir::lit(10_i64))
            .and(field.lte(goose_ir::lit(20_i64))),
    };
    let catalog = HashMap::new();
    let mut sizer = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
    // Size the wrapper first to exercise the combined scan and filter terms.
    assert_eq!(sizer.size(&redundant).est_rows, sizer.size(&scan).est_rows);
}

#[test]
fn scan_sizes_use_the_intersection_of_pushdown_and_outer_bounds() {
    let key = Field::new("key", DataType::Int64, true).with_id(goose_ir::next_column_id());
    let field = goose_ir::col_ref(&key);
    let mut scan = TableScanSpec::new("fixture", Schema::new(vec![key]));
    scan.filters.push(field.clone().gte(goose_ir::lit(20_i64)));
    let catalog = HashMap::new();
    let mut sizer = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
    let plan = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(scan)),
        predicate: field.clone().lt(goose_ir::lit(30_i64)),
    };
    let sized = sizer.size(&plan);
    // 900 non-null rows * 0.1 of the key domain; 0.1 is inexact, so the product
    // rounds to 90.00000000000001.
    assert_eq!(sized.est_rows, 90.00000000000001);
    let empty = sizer.size(&LogicalPlan::Filter {
        input: Box::new(plan),
        predicate: field.gt(goose_ir::lit(100_i64)),
    });
    assert_eq!(empty.est_rows, 0.0);
    assert_eq!(empty.est_bytes, 0);
}

#[test]
fn non_scan_filter_sizes_use_resolved_column_statistics() {
    let key = Field::new("key", DataType::Int64, true).with_id(goose_ir::next_column_id());
    let projected = Field::new("k", DataType::Int64, true).with_id(goose_ir::next_column_id());
    let scan = LogicalPlan::TableScan(TableScanSpec::new(
        "fixture",
        Schema::new(vec![key.clone()]),
    ));
    let proj = LogicalPlan::Project {
        input: Box::new(scan),
        exprs: vec![goose_ir::col_ref(&key)],
        schema: Schema::new(vec![projected.clone()]),
    };
    let filtered = LogicalPlan::Filter {
        input: Box::new(proj),
        predicate: goose_ir::col_ref(&projected)
            .gte(goose_ir::lit(20_i64))
            .and(goose_ir::col_ref(&projected).lt(goose_ir::lit(30_i64))),
    };
    let catalog = HashMap::new();
    let mut sizer = PlanSizer::new_with_stats(&catalog, Some(&Bounds));
    // Bounds reports 1000 rows, 100 nulls (900 non-null) uniformly over [0, 99]:
    // [20, 30) covers 10 of 100 discrete keys -> 90 surviving rows.
    assert_eq!(sizer.size(&filtered).est_rows, 90.00000000000001);
    // Without column statistics, same-column range bounds keep the single tightest
    // selectivity (0.33) rather than multiplying the two half-bounds.
    let mut no_stats = PlanSizer::new(&catalog);
    assert_eq!(
        no_stats.size(&filtered).est_rows,
        rows::DEFAULT_BASE_ROWS * 0.33
    );
}

#[test]
fn tight_memory_and_wide_cluster_reject_amplifying_broadcast_and_surface_cost_in_explain() {
    const MIB: u64 = 1024 * 1024;
    struct DistStub {
        name: &'static str,
        schema: Schema,
        rows: u64,
        bytes: u64,
    }
    impl TableSource for DistStub {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.name
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn supports_distributed_scan(&self) -> bool {
            true
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(self.bytes)
        }
        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            Some(goose_ir::stats::Estimate::Exact {
                value: self.rows,
                source: goose_ir::stats::Provenance::Catalog,
            })
        }
        fn plan_morsels(
            &self,
            _req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<
            (Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats),
            goose_vector::IoError,
        > {
            Ok((Vec::new(), goose_vector::ScanPlanStats::default()))
        }
        fn read_morsel(
            &self,
            _morsel: &goose_vector::IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<goose_vector::RowVector>, goose_vector::IoError> {
            Ok(Vec::new())
        }
    }

    let fact_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(goose_ir::ColumnId(1)),
        Field::new("v", DataType::Int64, false).with_id(goose_ir::ColumnId(2)),
    ]);
    let dim_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(goose_ir::ColumnId(3)),
        Field::new("v", DataType::Int64, false).with_id(goose_ir::ColumnId(4)),
    ]);
    let fact_scan = LogicalPlan::TableScan(TableScanSpec::new("fact", fact_schema.clone()));
    let dim_scan = LogicalPlan::TableScan(TableScanSpec::new("dim", dim_schema.clone()));
    let out_schema = fact_schema.merge(&dim_schema);
    let join = LogicalPlan::Join {
        left: Box::new(fact_scan),
        right: Box::new(dim_scan),
        kind: JoinType::Inner.into(),
        condition: Some(col_ref(fact_schema.field(0)).eq(col_ref(dim_schema.field(0)))),
        schema: out_schema,
    };
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "fact".into(),
        Arc::new(DistStub {
            name: "fact",
            schema: fact_schema,
            rows: 10_000_000,
            bytes: 300 * MIB,
        }),
    );
    catalog.insert(
        "dim".into(),
        Arc::new(DistStub {
            name: "dim",
            schema: dim_schema,
            rows: 500_000,
            bytes: 16 * MIB,
        }),
    );

    // 16 MiB dim joining 300 MiB fact:
    // - Unbounded 4 workers: broadcasts and surfaces non-zero N-copy work/state in EXPLAIN.
    // - Unbounded 16 workers: N-copy amplification makes Repartition cheaper than Broadcast.
    // - Unbounded 64 workers: dynamic threshold (~11.3 MiB) rejects 16 MiB broadcast.
    // - Tight 64 MiB memory pool on 4 workers: dynamic threshold (8 MiB) rejects 16 MiB broadcast
    //   even at 4 workers.
    let mk_cfg = |workers, memory_limit_bytes| ExecutionConfig {
        execution_mode: goose_exec::ExecutionMode::DistributedInProcess {
            num_workers: workers,
        },
        broadcast_threshold_bytes: 32 * MIB,
        memory_limit_bytes,
        ..ExecutionConfig::default()
    };

    let cfg_4w = mk_cfg(4, None);
    let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&join, 4)
        .unwrap();
    assert!(
        plan_4w.display_tree().contains("Broadcast"),
        "4w unbounded should broadcast 16 MiB dim:\n{}",
        plan_4w.display_tree()
    );
    let explain_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .explain_for_workers(&join, 4)
        .unwrap();
    assert!(
        explain_4w.contains("BroadcastRight=(exchange=")
            && explain_4w.contains("work=")
            && !explain_4w.contains("work=0B state=0B"),
        "EXPLAIN must surface non-zero broadcast build work/state:\n{explain_4w}"
    );

    for workers in [16usize, 64usize] {
        let cfg_w = mk_cfg(workers, None);
        let plan = PhysicalPlanner::new(&cfg_w, &catalog)
            .plan_for_workers(&join, workers)
            .unwrap();
        assert!(
            !plan.display_tree().contains("Broadcast"),
            "{workers}w must switch 16 MiB dim to hash repartition:\n{}",
            plan.display_tree()
        );
    }

    let tight = mk_cfg(4, Some((64 * MIB) as usize));
    let plan_tight = PhysicalPlanner::new(&tight, &catalog)
        .plan_for_workers(&join, 4)
        .unwrap();
    assert!(
        !plan_tight.display_tree().contains("Broadcast"),
        "tight 64 MiB memory pool on 4w must reject 16 MiB broadcast:\n{}",
        plan_tight.display_tree()
    );
}
