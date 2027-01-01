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

use LogicalPlan as L;
use goose_distributed::Coordinator;
use goose_distributed::test_utils::ext::*;
use goose_exec::FastPath;
use goose_exec::config::ExecutionMode;
use goose_exec::test_utils::operators::distinct::SetOp;
use goose_io::IoMorsel;
use goose_io::ScanPlanStats;
use goose_ir::BinaryOp;
use goose_ir::lit;
use goose_ir::test_support::bind_test_plan;
use goose_vector::RowVector;

use super::*;

struct Stats(Schema);
impl TableSource for Stats {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        "t"
    }
    fn schema(&self) -> &Schema {
        &self.0
    }
    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Point {
            value: 1_000_000,
            source: goose_ir::stats::Provenance::Unspecified,
        })
    }
    fn distinct_estimate(&self, col: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        (col == "k").then_some(goose_ir::stats::Estimate::Point {
            value: 100,
            source: goose_ir::stats::Provenance::Unspecified,
        })
    }
    fn estimated_equality_rows(&self, col: &str, value: &ScalarValue) -> Option<f64> {
        (col == "status" && *value == ScalarValue::Int64(1)).then_some(400_000.)
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(12_000_000)
    }
    fn plan_morsels(
        &self,
        _: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
        unreachable!()
    }
    fn read_morsel(
        &self,
        _: &IoMorsel,
        _: usize,
    ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
        unreachable!()
    }
}
fn fields(names: &[&str]) -> Schema {
    Schema::new(
        names
            .iter()
            .map(|n| Field::new(*n, DataType::Int64, false))
            .collect(),
    )
}
#[test]
fn runtime_filter_estimates_use_split_frequencies_and_scan_limits() {
    let schema = fields(&["status"]);
    let source = Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>;
    let catalog = HashMap::from([("t".into(), source)]);
    let mut scan = TableScanSpec::new("t", schema);
    scan.filters.push(goose_ir::binary(
        col("status"),
        goose_ir::BinaryOp::Eq,
        lit(1i64),
    ));
    assert_eq!(
        cardinality::estimated_scan_rows(&scan, &catalog),
        Some(400_000.)
    );
    let sizes = size::PlanSizer::new_with_stats(&catalog, None);
    assert_eq!(sizes.scan(&scan, &scan.filters).est_rows, 400_000.0);
    let mut extra = scan.filters.clone();
    extra.push(scan.filters[0].clone());
    assert_eq!(sizes.scan(&scan, &extra).est_rows, 400_000.0);
    extra.push(lit(false));
    assert!(sizes.scan(&scan, &extra).est_rows < 400_000.0);
    scan.limit = Some(5);
    assert_eq!(cardinality::estimated_scan_rows(&scan, &catalog), Some(5.));
}

fn values(name: &str, ns: &[i64]) -> L {
    L::Values {
        schema: fields(&[name]),
        rows: ns.iter().map(|&n| vec![ScalarValue::Int64(n)]).collect(),
    }
}
fn join(l: L, r: L, kind: JoinType) -> L {
    let ls = l.schema();
    let rs = r.schema();
    let schema = Schema::new(
        ls.fields
            .iter()
            .map(|f| {
                f.clone()
                    .with_nullable(kind == JoinType::Right || f.nullable)
            })
            .chain(rs.fields.iter().cloned())
            .collect(),
    );
    L::Join {
        left: Box::new(l),
        right: Box::new(r),
        kind: goose_ir::JoinKind::Regular(kind),
        condition: Some(col_ref(ls.field(0)).eq(col_ref(rs.field(0)))),
        schema,
    }
}
#[test]
fn join_reorder_projects_prune_dead_columns_and_preserve_fallible_evaluation() {
    let input_schema = fields(&["a", "b", "c"]).with_global_ids();
    let reordered_schema = fields(&["x", "y", "dead"]).with_global_ids();
    let projected_schema = fields(&["kept", "unused", "checked"]).with_global_ids();
    let input = PhysicalPlan::Values {
        rows: vec![],
        schema: input_schema.clone(),
    };
    let reordered = PhysicalPlan::Project {
        input: Box::new(input),
        exprs: vec![
            col_ref(input_schema.field(1)),
            col_ref(input_schema.field(0)),
            col_ref(input_schema.field(2)),
        ],
        schema: reordered_schema.clone(),
    };
    let mut projected = PhysicalPlan::Project {
        input: Box::new(reordered),
        exprs: vec![
            col_ref(reordered_schema.field(1)),
            col_ref(reordered_schema.field(2)),
            goose_ir::cast(col_ref(reordered_schema.field(0)), DataType::Int8),
        ],
        schema: projected_schema.clone(),
    };
    prune_join_outputs(
        &mut projected,
        &HashSet::from([projected_schema.field(0).column_id()]),
        &HashMap::new(),
    );
    let PhysicalPlan::Project {
        input,
        exprs,
        schema,
    } = projected
    else {
        unreachable!()
    };
    assert!(matches!(*input, PhysicalPlan::Values { .. }));
    assert!(schema.same_layout(&fields(&["kept", "checked"])));
    assert_eq!(
        exprs,
        vec![
            col_ref(input_schema.field(0)),
            goose_ir::cast(col_ref(input_schema.field(1)), DataType::Int8)
        ]
    );
}

#[test]
fn top_n_uses_candidate_heap_for_small_limits_and_columnar_sort_for_large_limits() {
    let schema = fields(&["k", "v"]).with_global_ids();
    let catalog = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let config = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&config, &catalog);
    let plan = |planner: &PhysicalPlanner, fetch| {
        planner
            .plan(&L::Limit {
                input: Box::new(L::Sort {
                    input: Box::new(L::TableScan(TableScanSpec::new("t", schema.clone()))),
                    exprs: vec![SortExpr::new(col_ref(schema.field(1)), false, false)],
                }),
                skip: 0,
                fetch: Some(fetch),
            })
            .unwrap()
    };
    assert!(matches!(
        plan(&planner, 16),
        PhysicalPlan::TopN { fetch: 16, .. }
    ));
    assert!(
        matches!(plan(&planner, 500_000), PhysicalPlan::Limit {input, skip: 0, fetch: Some(500_000)} if matches!(*input, PhysicalPlan::Sort {..}))
    );
    let limited = config.with_memory_limit_bytes(Some(256 * 1024 * 1024));
    let planner = PhysicalPlanner::new(&limited, &catalog);
    assert!(matches!(plan(&planner, 500_000), PhysicalPlan::TopN { .. }));
    let known = HashMap::from([(
        "t".to_owned(),
        Arc::new(goose_vector::MemoryTableSource::new(
            "t",
            schema.clone(),
            vec![],
        )) as Arc<dyn TableSource>,
    )]);
    let planner = PhysicalPlanner::new(&limited, &known);
    assert!(matches!(
        plan(&planner, 500_000),
        PhysicalPlan::Limit { .. }
    ));
}

#[test]
fn union_topn_maps_by_slot_and_keeps_final_order() {
    let out = fields(&["k", "v"]);
    let left = fields(&["a", "b"]);
    let right = fields(&["b", "a"]);
    let catalog = HashMap::from([
        (
            "l".to_owned(),
            Arc::new(Stats(left.clone())) as Arc<dyn TableSource>,
        ),
        (
            "r".to_owned(),
            Arc::new(Stats(right.clone())) as Arc<dyn TableSource>,
        ),
    ]);
    let build = |limit, key: Expr, projection: Option<Vec<Expr>>| {
        let cfg = ExecutionConfig::default()
            .with_num_drivers(4)
            .with_memory_limit_bytes(limit);
        let input = L::Union {
            inputs: vec![
                L::TableScan(TableScanSpec::new("l", left.clone())),
                L::TableScan(TableScanSpec::new("r", right.clone())),
            ],
            schema: out.clone(),
        };
        let input = match projection {
            Some(exprs) => L::Project {
                input: Box::new(L::Union {
                    inputs: vec![
                        L::TableScan(TableScanSpec::new("l", left.clone())),
                        L::TableScan(TableScanSpec::new("r", right.clone())),
                    ],
                    schema: out.with_qualifier("q"),
                }),
                exprs,
                schema: fields(&["v", "k"]),
            },
            None => input,
        };
        PhysicalPlanner::new(&cfg, &catalog)
            .plan_for_workers(
                &bind_test_plan(L::Limit {
                    input: Box::new(L::Sort {
                        input: Box::new(input),
                        exprs: vec![SortExpr::new(key, false, true)],
                    }),
                    skip: 0,
                    fetch: Some(16),
                }),
                1,
            )
            .unwrap()
    };
    let limit = Some(256 * 1024 * 1024);
    let PhysicalPlan::TopN {
        input,
        exprs,
        fetch,
    } = build(limit, col("v"), None)
    else {
        panic!("expected global top n")
    };
    assert_eq!(fetch, 16);
    assert_eq!(
        exprs,
        vec![SortExpr::new(col_ref(input.schema().field(1)), false, true)]
    );
    let PhysicalPlan::Union { inputs, .. } = *input else {
        panic!("expected union")
    };
    assert_eq!(inputs.len(), 2);
    for (branch, expected) in inputs.iter().zip(["b", "a"]) {
        let PhysicalPlan::TopN {
            input: branch_in,
            exprs,
            fetch: 16,
            ..
        } = branch
        else {
            panic!("expected local top n")
        };
        let expected_field = branch_in.schema().field(1).clone();
        assert_eq!(expected_field.name, expected);
        assert_eq!(
            *exprs,
            vec![SortExpr::new(col_ref(&expected_field), false, true)]
        );
    }
    for plan in [
        build(None, col("v"), None),
        build(Some(1024), col("v"), None),
        build(limit, goose_ir::cast(col("v"), DataType::Int8), None),
    ] {
        let PhysicalPlan::TopN { input, .. } = plan else {
            panic!()
        };
        let PhysicalPlan::Union { inputs, .. } = *input else {
            panic!()
        };
        assert!(
            inputs
                .iter()
                .all(|b| !matches!(b, PhysicalPlan::TopN { .. }))
        );
    }

    // Cross only direct projections. A fallible expression on a discarded
    // row still has to be evaluated even when it isn't an ordering key.
    for (payload, expected) in [
        (col("k"), true),
        (
            goose_ir::cast(goose_ir::cast(col("k"), DataType::Int8), DataType::Int64),
            false,
        ),
    ] {
        let plan = build(limit, col("v"), Some(vec![col("v"), payload]));
        let PhysicalPlan::TopN { input, .. } = plan else {
            panic!()
        };
        let PhysicalPlan::Project { input, .. } = *input else {
            panic!()
        };
        let PhysicalPlan::Union { inputs, .. } = *input else {
            panic!()
        };
        for (branch, name) in inputs.iter().zip(["b", "a"]) {
            match branch {
                PhysicalPlan::TopN {
                    input: branch_in,
                    exprs,
                    ..
                } => {
                    assert!(expected);
                    let schema = branch_in.schema();
                    let f = schema.field(1);
                    assert_eq!(f.name, name);
                    assert_eq!(*exprs, vec![SortExpr::new(col_ref(f), false, true)]);
                }
                _ => assert!(!expected),
            }
        }
    }
}

#[test]
fn recursive_size_uses_projected_bytes_domains_and_query_scoped_ctes() {
    let schema = fields(&["k", "v"]).with_global_ids();
    let k = col_ref(schema.field(0));
    let catalog = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let mut s = size::PlanSizer::new(&catalog);
    let mut spec = TableScanSpec::new("t", schema.clone());
    spec.projection = Some(vec![0]);
    assert_eq!(s.size(&L::TableScan(spec.clone())).est_bytes, 8_000_000);
    let keys = Expr::InList {
        expr: Box::new(k.clone()),
        list: vec![lit(1i64), lit(3i64)],
        negated: false,
    };
    spec.filters = vec![
        keys.clone(),
        k.clone().gte(lit(1i64)),
        k.clone().lte(lit(3i64)),
    ];
    let filtered = L::Filter {
        input: Box::new(L::TableScan(spec)),
        predicate: keys,
    };
    let f = s.size(&filtered);
    assert_eq!(
        (f.est_rows, f.est_bytes, f.base_rows),
        (20_000., 160_000, 1_000_000.)
    );
    let agg_schema = Schema::new(vec![schema.field(0).clone()]);
    let agg = L::Aggregate {
        input: Box::new(filtered),
        group_exprs: vec![k.clone()],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: agg_schema.clone(),
    };
    let cte_ref = L::CteRef {
        id: 7,
        schema: agg.schema(),
    };
    let cte = L::WithCtes {
        ctes: vec![goose_ir::CteDef {
            materialized: false,
            id: 7,
            plan: agg,
        }],
        body: Box::new(cte_ref.clone()),
    };
    assert_eq!(s.size(&cte).est_rows, 2.);
    let top = L::Limit {
        input: Box::new(L::Sort {
            input: Box::new(L::distinct(cte_ref)),
            exprs: vec![],
        }),
        skip: 0,
        fetch: Some(1),
    };
    let l = L::Limit {
        input: Box::new(top),
        skip: 0,
        fetch: Some(1),
    };
    let win = L::Window {
        input: Box::new(l),
        window_exprs: vec![],
        partition_limit: None,
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("w", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };
    assert_eq!(s.size(&win).est_bytes, 16);
    let proj = L::Project {
        input: Box::new(win),
        exprs: vec![k.clone()],
        schema: agg_schema,
    };
    let expand = L::Aggregate {
        input: Box::new(proj),
        group_exprs: vec![k],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![0],
            },
            goose_ir::GroupingSet {
                id: 2,
                keys: vec![0],
            },
        ],
        aggr_exprs: vec![],
        default_groups: vec![],
        schema: fields(&["k", "gid"]),
    };
    assert_eq!(s.size(&expand).est_rows, 3.);
    let expand_k = L::Project {
        input: Box::new(expand),
        exprs: vec![col("k")],
        schema: fields(&["k"]),
    };
    let branches = vec![expand_k.clone(), cte.clone()];
    assert_eq!(
        s.size(&L::Union {
            inputs: branches,
            schema: cte.schema()
        })
        .est_rows,
        5.
    );
    assert_eq!(
        s.size(&join(expand_k, cte, JoinType::Cross)).base_rows,
        1_000_000.
    );
}
#[test]
fn symmetric_broadcast_preserves_schema_collisions_and_outer_rows() {
    let catalog = HashMap::new();
    let mut cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 });
    cfg.broadcast_threshold_bytes = 8;
    for kind in [JoinType::Inner, JoinType::Right] {
        let left = L::Values {
            schema: fields(&["k"]).with_global_ids(),
            rows: vec![vec![ScalarValue::Int64(2)]],
        };
        let right = L::Values {
            schema: fields(&["k"]).with_global_ids(),
            rows: [1, 2, 3]
                .into_iter()
                .map(|n| vec![ScalarValue::Int64(n)])
                .collect(),
        };
        let mut logical = join(left, right, kind);
        if let L::Join {
            left, condition, ..
        } = &mut logical
        {
            let extra = col_ref(left.schema_ref().field(0)).eq(lit(2i64));
            *condition = Some(match condition.take() {
                Some(prev) => prev.and(extra),
                None => extra,
            });
        }
        let logical = bind_test_plan(logical);
        let p = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
        assert_eq!(p.schema(), logical.schema());
        assert!(matches!(&p, PhysicalPlan::Project { .. }));
        assert_eq!(p.display_tree().matches("Broadcast").count(), 1);
        let (batches, _) = Coordinator::execute(&p, &cfg, &catalog).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        rows.sort_by_key(|r| r[1].clone());
        let pair = |n| {
            vec![
                if n == 2 {
                    ScalarValue::Int64(n)
                } else {
                    ScalarValue::Null(DataType::Int64)
                },
                ScalarValue::Int64(n),
            ]
        };
        assert_eq!(
            rows,
            if kind == JoinType::Right {
                vec![pair(1), pair(2), pair(3)]
            } else {
                vec![pair(2)]
            }
        );
    }
}
#[test]
fn broadcast_requires_cost_asymmetry_and_sees_reduced_subtrees() {
    let source = fields(&["k"]);
    let catalog = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(source.clone())) as Arc<dyn TableSource>,
    )]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let scan = L::TableScan(TableScanSpec::new("t", source.clone()));
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let equal = planner
        .plan(&bind_test_plan(join(
            L::TableScan(TableScanSpec::new("t", fields(&["k"]).with_global_ids())),
            L::TableScan(TableScanSpec::new("t", fields(&["k"]).with_global_ids())),
            JoinType::Inner,
        )))
        .unwrap();
    assert_eq!(
        equal
            .display_tree()
            .matches("ShuffleExchangeExec: Hash")
            .count(),
        2
    );
    let small = L::Aggregate {
        input: Box::new(scan.clone()),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: source,
    };
    let joined = join(small, values("v", &[3, 5]), JoinType::Inner);
    let joined_schema = joined.schema().with_global_ids();
    let p = planner
        .plan(&bind_test_plan(L::WithCtes {
            ctes: vec![goose_ir::CteDef {
                materialized: false,
                id: 4,
                plan: joined,
            }],
            body: Box::new(join(
                L::TableScan(TableScanSpec::new("t", fields(&["k"]).with_global_ids())),
                L::CteRef {
                    id: 4,
                    schema: joined_schema,
                },
                JoinType::Left,
            )),
        }))
        .unwrap();
    let PhysicalPlan::WithCtes { body, .. } = p else {
        panic!("expected WithCtes")
    };
    assert!(
        matches!(*body,PhysicalPlan::HashJoin{left,right,..} if matches!(*left,PhysicalPlan::Scan{..}) && matches!(*right,PhysicalPlan::Exchange{partitioning:Partitioning::Broadcast,..}))
    );
}

#[test]
fn runtime_filters_reach_broadcast_probes_and_equivalent_sibling_builds() {
    use goose_io::ParquetTableSource;
    use goose_io::write_parquet_file;
    use goose_vector::Vector;
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let mut catalog = HashMap::<String, Arc<dyn TableSource>>::new();
    let dir = std::env::temp_dir().join(format!("goose_c2_broadcast_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["fk", "dk", "sk"] {
        let schema = fields(&[name]);
        let data = (0..512).map(ScalarValue::Int64).collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &data).unwrap()],
        )
        .unwrap();
        let path = dir.join(format!("{name}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 8).unwrap();
        catalog.insert(
            name.into(),
            Arc::new(ParquetTableSource::open(name, vec![path]).unwrap()),
        );
    }
    let scan_plan = |name: &str| PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, fields(&[name]).with_global_ids()),
    };
    let col_in = |plan: &PhysicalPlan, name: &str| {
        let s = plan.schema();
        col_ref(s.field(s.index_of(name).unwrap()))
    };
    let dk_scan = scan_plan("dk");
    let dk_col = col_in(&dk_scan, "dk");
    let selected = PhysicalPlan::Filter {
        input: Box::new(dk_scan),
        predicate: dk_col.lt(lit(4i64)),
    };
    let inner = |left: PhysicalPlan, right: PhysicalPlan, l: &str, r: &str| {
        let l_expr = col_in(&left, l);
        let r_expr = col_in(&right, r);
        PhysicalPlan::HashJoin {
            build_side: Default::default(),
            schema: left.schema().merge(&right.schema()),
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            on: vec![(l_expr, r_expr)],
            null_equals_null: vec![],
            filter: None,
            output_projection: None,
        }
    };
    let first = inner(scan_plan("fk"), selected, "fk", "dk");
    let broadcast = PhysicalPlan::Exchange {
        input: Box::new(first.clone()),
        partitioning: Partitioning::Broadcast,
    };
    let PhysicalPlan::HashJoin { right, .. } = &first else {
        unreachable!()
    };
    assert_eq!(
        cardinality::published_probe_keys(&broadcast, 0, &catalog),
        cardinality::estimated_filter_rows(right, &catalog)
    );
    assert_eq!(
        cardinality::published_probe_keys(&broadcast, 1, &catalog),
        None
    );
    let sk_scan = scan_plan("sk");
    let sk_col = col_in(&sk_scan, "sk");
    let sibling = PhysicalPlan::Project {
        input: Box::new(sk_scan),
        exprs: vec![sk_col],
        schema: fields(&["alias"]).with_global_ids(),
    };
    for probe in ["fk", "dk"] {
        let plan = inner(first.clone(), sibling.clone(), probe, "alias");
        let (out, prof) =
            Coordinator::execute(&plan, &cfg.clone().with_morsel_size(8), &catalog).unwrap();
        assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 4);
        let tree = prof.format_tree();
        assert!(
            tree.contains("MorselScanExec (sk) [runtime filters: sk"),
            "{tree}"
        );
    }
    let local = cfg.clone().with_morsel_size(8);
    // The upper join constrains a payload of the preceding build, not its join
    // key. Its membership must be applied to that specific scan occurrence.
    let order_schema = fields(&["order_id", "customer_id"]).with_global_ids();
    let ids: Vec<_> = (0..512).map(ScalarValue::Int64).collect();
    let customers: Vec<_> = (0..512).map(|i| ScalarValue::Int64(i % 100)).collect();
    let order_batch = RowVector::new(
        Arc::new(order_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Int64, &customers).unwrap(),
        ],
    )
    .unwrap();
    let path = dir.join("orders.parquet");
    write_parquet_file(&path, &order_schema, &[order_batch], 16).unwrap();
    catalog.insert(
        "orders".into(),
        Arc::new(ParquetTableSource::open("orders", vec![path]).unwrap()),
    );
    let orders = PhysicalPlan::Scan {
        spec: TableScanSpec::new("orders", order_schema),
    };
    let fact_orders = inner(scan_plan("fk"), orders, "fk", "order_id");
    let dk_filter_scan = scan_plan("dk");
    let dk_filter_col = col_in(&dk_filter_scan, "dk");
    let few = dk_filter_col.clone().lt(lit(4i64));
    for (kind, predicate, estimated_small, count, routed) in [
        (JoinType::Inner, few.clone(), true, 24, true),
        (JoinType::Left, few.clone(), true, 512, false),
        // The estimate allows reordering, but 500 of the 512 build rows survive.
        (
            JoinType::Inner,
            dk_filter_col.clone().lt(lit(500i64)),
            true,
            512,
            false,
        ),
        // Only four survive, but the estimated union covers over half the input.
        (
            JoinType::Inner,
            few.clone().or(dk_filter_col.lt(lit(2i64))),
            false,
            24,
            false,
        ),
    ] {
        let dimension = PhysicalPlan::Filter {
            input: Box::new(dk_filter_scan.clone()),
            predicate,
        };
        assert_eq!(
            cardinality::estimated_filter_rows(&dimension, &catalog).unwrap() < 256.0,
            estimated_small
        );
        let mut chain = inner(fact_orders.clone(), dimension, "customer_id", "dk");
        if let PhysicalPlan::HashJoin { join_type, .. } = &mut chain {
            *join_type = kind;
        }
        let (out, profile) = Coordinator::execute(&chain, &local, &catalog).unwrap();
        assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), count);
        let tree = profile.format_tree();
        let scan = tree
            .lines()
            .find(|l| l.contains("MorselScanExec (orders)"))
            .unwrap();
        assert_eq!(scan.contains("customer_id exact"), routed, "{tree}");
        let expected_scan_rows = if routed { 24 } else { 512 };
        assert!(
            scan.contains(&format!("rows_out={expected_scan_rows},")),
            "{tree}"
        );
    }
    // The later dimension accepts keys 0..4. A SUM overflow on discarded key
    // 63 must still be reported. A narrower measure admits the same filter.
    for precision in [9, 38] {
        let ty = DataType::Decimal(precision, 0);
        let schema = Schema::new(vec![
            Field::new("product", DataType::Int64, false),
            Field::new("amount", ty.clone(), false),
        ])
        .with_global_ids();
        let products = (0..512)
            .map(|i| ScalarValue::Int64(i % 64))
            .collect::<Vec<_>>();
        let amounts = (0..512)
            .map(|i| {
                let n = if precision == 38 && i == 63 {
                    10_i128.pow(38) - 1
                } else {
                    1
                };
                ScalarValue::Decimal128(n, precision, 0)
            })
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &products).unwrap(),
                Vector::from_scalars(&ty, &amounts).unwrap(),
            ],
        )
        .unwrap();
        let path = dir.join(format!("measure_{precision}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 16).unwrap();
        catalog.insert(
            "measure".into(),
            Arc::new(ParquetTableSource::open("measure", vec![path]).unwrap()),
        );
        let group_schema = Schema::new(vec![
            schema.field(0).clone(),
            Field::new("total", DataType::Decimal(38, 0), true).with_id(goose_ir::next_column_id()),
        ]);
        let group = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("measure", schema.clone()),
            }),
            mode: HashAggMode::Single,
            group_exprs: vec![col_ref(schema.field(0))],
            aggr_exprs: vec![goose_ir::sum(col_ref(schema.field(1)))],
            schema: group_schema.clone(),
            default_key_positions: vec![],
            default_groups: vec![],
        };
        assert_eq!(
            super::filter_lineage::published_group_key(&group, 0, &catalog),
            (precision == 9).then_some(0),
        );
        let having = PhysicalPlan::Filter {
            input: Box::new(group.clone()),
            predicate: col_ref(group_schema.field(1)).gt(lit(0i64)),
        };
        let probe = inner(scan_plan("fk"), having.clone(), "fk", "product");
        let dimension = PhysicalPlan::Filter {
            input: Box::new(dk_filter_scan.clone()),
            predicate: few.clone(),
        };
        let chain = inner(probe, dimension.clone(), "fk", "dk");
        let result = Coordinator::execute(&chain, &local, &catalog);
        if precision == 38 {
            assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Overflow);
        } else {
            let (out, prof) = result.unwrap();
            assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 4);
            let tree = prof.format_tree();
            assert!(
                tree.contains("MorselScanExec (measure) [runtime filters: product exact"),
                "{tree}"
            );
            let elide_dimension = |probe, key| {
                let mut plan = inner(probe, dimension.clone(), key, "dk");
                if let PhysicalPlan::HashJoin {
                    left,
                    output_projection,
                    schema,
                    ..
                } = &mut plan
                {
                    *output_projection = Some((vec![0], vec![]));
                    *schema = Schema::new(vec![left.schema().field(0).clone()]);
                }
                plan
            };
            let sk_small_scan = scan_plan("sk");
            let sk_small_col = col_in(&sk_small_scan, "sk");
            let small = PhysicalPlan::Filter {
                input: Box::new(sk_small_scan),
                predicate: sk_small_col.lt(lit(2i64)),
            };
            let seeded = inner(scan_plan("fk"), small, "fk", "sk");
            let plan = elide_dimension(inner(seeded, having.clone(), "fk", "product"), "fk");
            let (rows, profile) = Coordinator::execute(&plan, &local, &catalog).unwrap();
            let mut keys: Vec<_> = rows
                .iter()
                .flat_map(|b| b.active_indices().map(|i| b.get_row(i)))
                .collect();
            keys.sort_by_key(|r| match r[0] {
                ScalarValue::Int64(k) => k,
                _ => unreachable!(),
            });
            assert_eq!(
                keys,
                vec![vec![ScalarValue::Int64(0)], vec![ScalarValue::Int64(1)]]
            );
            let tree = profile.format_tree();
            assert!(tree.contains("elided-exact-rf"), "{tree}");
            assert!(
                tree.lines().any(
                    |line| line.contains("MorselScanExec (dk) [runtime filters: dk")
                        && line.contains("rows_out=2,")
                ),
                "{tree}"
            );

            let raw =
                Schema::new(vec![Field::new("fk32", DataType::Int32, false)]).with_global_ids();
            let fk32_col = col_ref(raw.field(0));
            let values = (0..512).map(ScalarValue::Int32).collect::<Vec<_>>();
            let batch = RowVector::new(
                Arc::new(raw.clone()),
                vec![Vector::from_scalars(&DataType::Int32, &values).unwrap()],
            )
            .unwrap();
            let path = dir.join("fk32.parquet");
            write_parquet_file(&path, &raw, &[batch], 8).unwrap();
            catalog.insert(
                "fk32".into(),
                Arc::new(ParquetTableSource::open("fk32", vec![path]).unwrap()),
            );
            let wide = PhysicalPlan::Project {
                input: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("fk32", raw),
                }),
                exprs: vec![goose_ir::cast(fk32_col, DataType::Int64)],
                schema: fields(&["wide"]).with_global_ids(),
            };
            let plan = elide_dimension(inner(wide, having.clone(), "wide", "product"), "wide");
            let (rows, profile) = Coordinator::execute(&plan, &local, &catalog).unwrap();
            assert_eq!(rows.iter().map(RowVector::active_rows).sum::<usize>(), 4);
            let tree = profile.format_tree();
            assert!(tree.contains("elided-exact-rf"), "{tree}");
            assert!(
                tree.contains("MorselScanExec (fk32) [runtime filters: fk32 exact"),
                "{tree}"
            );
            assert!(
                !tree.contains("MorselScanExec (measure) [runtime filters: product exact"),
                "{tree}"
            );

            let product = col_ref(group_schema.field(0));
            for (expr, expected) in [
                (
                    goose_ir::binary(
                        lit(1i64),
                        goose_ir::BinaryOp::IntDiv,
                        goose_ir::binary(lit(63i64), goose_ir::BinaryOp::Sub, product.clone()),
                    ),
                    goose_ir::ErrorCode::DivisionByZero,
                ),
                (
                    goose_ir::cast(
                        goose_ir::binary(product, goose_ir::BinaryOp::Mul, lit(3i64)),
                        DataType::Int8,
                    ),
                    goose_ir::ErrorCode::Overflow,
                ),
            ] {
                let checked = PhysicalPlan::Filter {
                    input: Box::new(group.clone()),
                    predicate: expr.gt(lit(0i64)),
                };
                let plan = elide_dimension(inner(scan_plan("fk"), checked, "fk", "product"), "fk");
                let err = Coordinator::execute(&plan, &local, &catalog).unwrap_err();
                assert_eq!(err.code, expected, "{err}");
            }
        }
    }
    for kind in [JoinType::Inner, JoinType::LeftSemi] {
        let mut nested = inner(scan_plan("sk"), scan_plan("dk"), "sk", "dk");
        let sk_field = if let PhysicalPlan::HashJoin {
            left,
            join_type,
            output_projection,
            schema,
            ..
        } = &mut nested
        {
            *join_type = kind;
            *output_projection = Some((vec![0], vec![]));
            let f = left.schema().field(0).clone();
            *schema = Schema::new(vec![f.clone()]);
            f
        } else {
            unreachable!()
        };
        let plan = inner(first.clone(), nested.clone(), "fk", "sk");
        let (out, profile) = Coordinator::execute(&plan, &local, &catalog).unwrap();
        assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 4);
        let tree = profile.format_tree();
        assert!(
            tree.lines()
                .any(|line| line.contains("MorselScanExec (sk)") && line.contains("rows_out=4,")),
            "{tree}"
        );

        if let PhysicalPlan::HashJoin { filter, .. } = &mut nested {
            *filter = Some(goose_ir::cast(col_ref(&sk_field), DataType::Int8).lt(lit(10i8)));
        }
        let plan = inner(first.clone(), nested, "fk", "sk");
        let err = Coordinator::execute(&plan, &local, &catalog).unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
    }
    let mut preserved = inner(first.clone(), sibling, "fk", "alias");
    if let PhysicalPlan::HashJoin { join_type, .. } = &mut preserved {
        *join_type = JoinType::Right;
    }
    let (out, _) = Coordinator::execute(&preserved, &local, &catalog).unwrap();
    assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 512);
    // Filtering the sibling to the four matched keys could hide its narrowing
    // cast error on independent build rows.
    let sk_fallible_scan = scan_plan("sk");
    let sk_fallible_col = col_in(&sk_fallible_scan, "sk");
    let fallible = PhysicalPlan::Project {
        input: Box::new(sk_fallible_scan),
        exprs: vec![
            sk_fallible_col.clone(),
            goose_ir::cast(sk_fallible_col, DataType::Int8),
        ],
        schema: Schema::new(vec![
            Field::new("alias", DataType::Int64, false),
            Field::new("checked", DataType::Int8, false),
        ])
        .with_global_ids(),
    };
    let plan = inner(first, fallible, "fk", "alias");
    assert!(Coordinator::execute(&plan, &local, &catalog).is_err());
    let workers = (0..2)
        .map(|_| {
            goose_distributed::WorkerNode::start_with_storage(
                "127.0.0.1:0",
                cfg.clone(),
                goose_lakehouse::io_storage_provider(),
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let cfg = cfg.with_execution_mode(ExecutionMode::DistributedTcp {
        worker_addrs: workers
            .iter()
            .map(goose_distributed::WorkerNode::addr)
            .collect(),
    });
    let scan = |n: &str| L::TableScan(TableScanSpec::new(n, fields(&[n])));
    for kind in [JoinType::LeftSemi, JoinType::Inner] {
        let reduced = L::Filter {
            input: Box::new(scan("dk")),
            predicate: col("dk").lt(lit(4i64)),
        };
        let mut logical = join(scan("fk"), reduced, kind);
        if let L::Join { schema, .. } = &mut logical
            && kind == JoinType::LeftSemi
        {
            *schema = fields(&["fk"])
        }
        let logical = bind_test_plan(logical);
        let plan = PhysicalPlanner::new(&cfg, &catalog)
            .plan(&bind_test_plan(logical))
            .unwrap();
        assert!(
            plan.display_tree()
                .contains("ShuffleExchangeExec: Broadcast")
        );
        let (out, prof) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 4);
        let tree = prof.format_tree();
        assert!(tree.contains("runtime filters: fk"), "{tree}");
        assert_eq!(
            tree.contains("elided-exact-rf"),
            kind == JoinType::LeftSemi,
            "{tree}"
        );
        assert!(prof.aggregate_pruned_row_groups() > 0, "{tree}");
    }
    // A committed dimension exchange filters both equivalent keys below the
    // next exchange, including the sibling scan on the other side of an inner join.
    let exchange = |input: PhysicalPlan, p| PhysicalPlan::Exchange {
        input: Box::new(input),
        partitioning: p,
    };
    let probe = inner(
        scan_plan("fk"),
        exchange(scan_plan("sk"), Partitioning::Broadcast),
        "fk",
        "sk",
    );
    let dk_nested_scan = scan_plan("dk");
    let dk_nested_col = col_in(&dk_nested_scan, "dk");
    let dimension = PhysicalPlan::Filter {
        input: Box::new(dk_nested_scan),
        // Every residue modulo 64 is present; a residue mask cannot reject any row.
        predicate: goose_ir::binary(
            dk_nested_col.clone().lt(lit(64_i64)),
            goose_ir::BinaryOp::Or,
            dk_nested_col.eq(lit(511_i64)),
        ),
    };
    let probe_fk = col_in(&probe, "fk");
    let dim_dk = col_in(&dimension, "dk");
    let nested = inner(
        exchange(probe, Partitioning::Hash(vec![probe_fk], 2)),
        exchange(dimension, Partitioning::Hash(vec![dim_dk], 2)),
        "fk",
        "dk",
    );
    let mut no_flip = cfg.clone();
    no_flip.aqe_broadcast_join_threshold_bytes = 0;
    let (out, prof) = Coordinator::execute(&nested, &no_flip, &catalog).unwrap();
    assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 65);
    let mut nodes: Vec<_> = prof.exchange_profiles.values().collect();
    let mut reached = HashSet::new();
    while let Some(node) = nodes.pop() {
        nodes.extend(&node.children);
        if let goose_exec::ProfileOperatorKind::Scan { table_name } = &node.kind
            && node.rf_meta.applied_producer_join_ids.contains(&0)
        {
            assert_eq!(
                node.metrics.rows_out, 65,
                "exchange membership on {table_name}"
            );
            reached.insert(table_name.as_str());
        }
    }
    assert_eq!(reached, HashSet::from(["fk", "sk"]));
    // A selective preserved input must keep its NULLs, unmatched rows and
    // duplicate payloads. The widely separated keys share a bounded wire bitmap.
    for (name, mut keys) in [
        ("preserved", vec![-1, 0, 1, 1, 8191, 1_000_000, 1_000_001]),
        // 262143 collides with the unmatched preserved key -1.
        ("fact", (0..8192).chain([262143, 1_000_000]).collect()),
    ] {
        let schema = Schema::new(vec![Field::new(name, DataType::Int64, true)]);
        let values = keys
            .drain(..)
            .map(ScalarValue::Int64)
            .chain([ScalarValue::Null(DataType::Int64)])
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        let path = dir.join(format!("{name}.parquet"));
        write_parquet_file(&path, &schema, &[batch], 512).unwrap();
        catalog.insert(
            name.into(),
            Arc::new(ParquetTableSource::open(name, vec![path]).unwrap()),
        );
    }
    for (kind, null_safe, expected) in [
        (JoinType::LeftSemi, false, 5),
        (JoinType::LeftAnti, false, 3),
        (JoinType::Left, false, 8),
        (JoinType::LeftAnti, true, 2),
    ] {
        let scan = |name: &str| PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, catalog[name].schema().with_global_ids()),
        };
        let left_scan = scan("preserved");
        let left_key = col_in(&left_scan, "preserved");
        let left = exchange(left_scan, Partitioning::Hash(vec![left_key.clone()], 2));
        let left = if kind == JoinType::LeftAnti && !null_safe {
            PhysicalPlan::Project {
                schema: left.schema(),
                exprs: vec![left_key.clone()],
                input: Box::new(left),
            }
        } else {
            left
        };
        let right_scan = scan("fact");
        let right_key = col_in(&right_scan, "fact");
        let right = exchange(right_scan, Partitioning::Hash(vec![right_key.clone()], 2));
        let schema = if kind == JoinType::Left {
            left.schema().merge(&right.schema())
        } else {
            left.schema()
        };
        let joined = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(left),
            right: Box::new(right),
            join_type: kind,
            on: vec![(left_key, right_key)],
            filter: None,
            null_equals_null: vec![null_safe],
            schema,
            output_projection: None,
        };
        let (out, prof) = Coordinator::execute(&joined, &cfg, &catalog).unwrap();
        assert_eq!(
            out.iter().map(RowVector::active_rows).sum::<usize>(),
            expected,
            "{kind:?}"
        );
        let mut nodes = prof.exchange_profiles.values().collect::<Vec<_>>();
        let mut filtered = None;
        while let Some(node) = nodes.pop() {
            nodes.extend(&node.children);
            if matches!(&node.kind,goose_exec::ProfileOperatorKind::Scan{table_name} if table_name=="fact")
                && node.rf_meta.applied_producer_join_ids.contains(&0)
            {
                filtered = Some(node.metrics.rows_out);
            }
        }
        if null_safe {
            assert_eq!(filtered, None);
        } else {
            // A periodic low-bit collision does not pass the hashed filter.
            assert_eq!(filtered, Some(4));
        }
    }
    drop(workers);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn aggregate_window_reuses_hash_but_default_rows_need_the_full_key() {
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;
    let schema = fields(&["a", "b"]);
    let seed_win = WindowExpr {
        func: WindowFunc::RowNumber,
        args: vec![],
        partition_by: vec![col("a")],
        order_by: vec![],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let input = L::Project {
        input: Box::new(L::Window {
            schema: WindowExpr::stage_schema(
                std::slice::from_ref(&seed_win),
                &["seed_rn"],
                None,
                &schema,
            )
            .unwrap(),
            window_exprs: vec![seed_win],
            input: Box::new(L::Values {
                schema: schema.clone(),
                rows: vec![],
            }),
            partition_limit: None,
        }),
        exprs: vec![col("a"), col("b")],
        schema: schema.clone(),
    };
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 });
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    for defaults in [
        vec![],
        vec![vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]],
    ] {
        let agg = L::Aggregate {
            input: Box::new(input.clone()),
            group_exprs: vec![col("a"), col("b")],
            aggr_exprs: vec![],
            schema: schema.clone(),
            grouping_sets: vec![],
            default_groups: defaults.clone(),
        };
        let win = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col("a"), col("b")],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let window = bind_test_plan(L::Window {
            schema: WindowExpr::stage_schema(std::slice::from_ref(&win), &["rn"], None, &schema)
                .unwrap(),
            window_exprs: vec![win],
            input: Box::new(agg),
            partition_limit: None,
        });
        let p = planner.plan(&window).unwrap();
        assert_eq!(
            p.display_tree()
                .matches("ShuffleExchangeExec: Hash")
                .count(),
            if defaults.is_empty() { 1 } else { 2 }
        );
        let (result, _) = Coordinator::execute(&p, &cfg, &catalog).unwrap();
        assert_eq!(
            result.iter().map(|b| b.num_rows).sum::<usize>(),
            defaults.len()
        );
    }
}

#[test]
fn aligned_small_aggregates_and_cte_references_join_without_replication() {
    let grouped = |name| L::Aggregate {
        input: Box::new(values(name, &[1, 2, 2, 3])),
        group_exprs: vec![col(name)],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: fields(&[name]),
    };
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let catalog = HashMap::new();
    let g = grouped("k");
    let c_left = L::CteRef {
        id: 5,
        schema: g.schema().with_global_ids(),
    };
    let c_right = L::CteRef {
        id: 5,
        schema: g.schema().with_global_ids(),
    };
    for (logical, expected_shuffles) in [
        (join(grouped("a"), grouped("b"), JoinType::Left), 2),
        (
            L::WithCtes {
                ctes: vec![goose_ir::CteDef {
                    materialized: false,
                    id: 5,
                    plan: g,
                }],
                body: Box::new(join(c_left, c_right, JoinType::Inner)),
            },
            1,
        ),
    ] {
        let logical = bind_test_plan(logical);
        let p = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
        let tree = p.display_tree();
        assert_eq!(
            tree.matches("ShuffleExchangeExec: Hash").count(),
            expected_shuffles,
            "{tree}"
        );
        assert!(!tree.contains("Broadcast"), "{tree}");
        let (out, _) = Coordinator::execute(&p, &cfg, &catalog).unwrap();
        assert_eq!(out.iter().map(|b| b.num_rows).sum::<usize>(), 3);
    }
}

#[test]
fn window_preference_maps_aliases_and_assigns_explicit_default_owners_over_tcp() {
    use goose_distributed::WorkerNode;
    use goose_io::MemoryTableSource;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;
    use goose_vector::Vector;
    let schema = fields(&["v", "k"]);
    let stats = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        [vec![3, 4, 9], vec![6, 8, 11]]
            .into_iter()
            .map(|values| {
                let vals = values
                    .into_iter()
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>();
                Vector::from_scalars(&DataType::Int64, &vals).unwrap()
            })
            .collect(),
    )
    .unwrap();
    for bs in [vec![], vec![batch]] {
        let data = HashMap::from([(
            "t".to_owned(),
            Arc::new(MemoryTableSource::new("t", schema.clone(), bs)) as Arc<dyn TableSource>,
        )]);
        for w in [2, 4] {
            let local = ExecutionConfig::default();
            let workers = (0..w)
                .map(|_| WorkerNode::start("127.0.0.1:0", local.clone()).unwrap())
                .collect::<Vec<_>>();
            let cfg = local
                .clone()
                .with_execution_mode(ExecutionMode::DistributedTcp {
                    worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
                });
            for narrow in [false, true] {
                let mut spec = TableScanSpec::new("t", schema.clone());
                if narrow {
                    spec.filters.push(col("k").eq(lit(6i64)));
                }
                for defaults in [
                    vec![],
                    vec![vec![ScalarValue::Int64(3), ScalarValue::Int64(6)]],
                ] {
                    let agg = L::Aggregate {
                        input: Box::new(L::TableScan(spec.clone())),
                        group_exprs: vec![col("v"), col("k")],
                        aggr_exprs: vec![],
                        schema: schema.clone(),
                        grouping_sets: vec![],
                        default_groups: defaults,
                    };
                    let projected = fields(&["v", "bucket"]);
                    let proj = L::Project {
                        input: Box::new(agg),
                        exprs: vec![col("v"), col("k")],
                        schema: projected.clone(),
                    };
                    let win = WindowExpr {
                        func: WindowFunc::Rank,
                        args: vec![],
                        partition_by: vec![col("bucket")],
                        order_by: vec![],
                        frame: None,
                        filter: None,
                        data_type: DataType::Int64,
                        ignore_nulls: false,
                    };
                    let logical = bind_test_plan(L::Window {
                        input: Box::new(proj),
                        schema: WindowExpr::stage_schema(
                            std::slice::from_ref(&win),
                            &["rank"],
                            None,
                            &projected,
                        )
                        .unwrap(),
                        window_exprs: vec![win],
                        partition_limit: None,
                    });
                    let p = PhysicalPlanner::new(&cfg, &stats).plan(&logical).unwrap();
                    assert_eq!(
                        p.display_tree()
                            .matches("ShuffleExchangeExec: Hash")
                            .count(),
                        if narrow { 2 } else { 1 },
                        "{}",
                        p.display_tree()
                    );
                    let sorted = |plan: &PhysicalPlan, cfg: &ExecutionConfig| {
                        let (batches, _) = Coordinator::execute(plan, cfg, &data).unwrap();
                        let mut rows = batches
                            .iter()
                            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
                            .collect::<Vec<_>>();
                        rows.sort();
                        rows
                    };
                    let baseline = PhysicalPlanner::new(&local, &stats).plan(&logical).unwrap();
                    assert_eq!(sorted(&p, &cfg), sorted(&baseline, &local));
                }
            }
        }
    }
}

#[test]
fn orients_local_builds_by_outer_cost_and_inner_memory_pressure() {
    struct SizedSource {
        name: String,
        schema: Schema,
        rows: u64,
        bytes: u64,
    }
    impl TableSource for SizedSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            &self.name
        }
        fn schema(&self) -> &Schema {
            &self.schema
        }
        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            Some(goose_ir::stats::Estimate::Exact {
                value: self.rows,
                source: goose_ir::stats::Provenance::Unspecified,
            })
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(self.bytes)
        }
        fn plan_morsels(
            &self,
            _: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
            unreachable!()
        }
        fn read_morsel(
            &self,
            _: &IoMorsel,
            _: usize,
        ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
            unreachable!()
        }
    }

    let l_schema = fields(&["lk", "lv"]);
    let r_schema = fields(&["rk", "rv"]);
    let mut stats: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    stats.insert(
        "small_l".to_string(),
        Arc::new(SizedSource {
            name: "small_l".into(),
            schema: l_schema.clone(),
            rows: 1_000,
            bytes: 16_000,
        }),
    );
    stats.insert(
        "big_r".to_string(),
        Arc::new(SizedSource {
            name: "big_r".into(),
            schema: r_schema.clone(),
            rows: 100_000,
            bytes: 1_600_000,
        }),
    );
    let logical = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "small_l",
            l_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new("big_r", r_schema.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(col("lk").eq(col("rk"))),
        schema: l_schema.merge(&r_schema),
    };
    let mut logical = bind_test_plan(logical);
    let cfg = ExecutionConfig::default();
    let plan = PhysicalPlanner::new(&cfg, &stats).plan(&logical).unwrap();
    let tree = plan.display_tree();
    assert!(
        tree.contains("HashJoinExec (Right)"),
        "expected Left -> Right flip when left << right:\n{tree}"
    );
    let L::Join {
        kind: goose_ir::JoinKind::Regular(join_type),
        ..
    } = &mut logical
    else {
        unreachable!()
    };
    *join_type = JoinType::Inner;
    for (limit, key_order) in [(None, "rk = lk"), (Some(1 << 20), "rk = lk")] {
        let cfg = cfg.clone().with_memory_limit_bytes(limit);
        let plan = PhysicalPlanner::new(&cfg, &stats).plan(&logical).unwrap();
        assert_eq!(plan.schema(), logical.schema());
        assert!(
            plan.display_tree().contains(key_order),
            "{}",
            plan.display_tree()
        );
    }
}

#[test]
fn local_filtered_groups_price_the_retained_payload_in_both_orientations() {
    let keys: Vec<_> = (0..200).map(|i| i % 4).collect();
    let groups = L::Filter {
        input: Box::new(L::Aggregate {
            input: Box::new(values("k", &keys)),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![goose_ir::count_star()],
            grouping_sets: vec![],
            default_groups: vec![],
            schema: fields(&["k", "n"]),
        }),
        predicate: col("n").gt(lit(1_i64)),
    };
    let catalog = HashMap::new();
    let config = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&config, &catalog);
    for (width, order) in [(1, "k = d0"), (32, "d0 = k")] {
        let peer = L::Values {
            schema: Schema::new(
                (0..width)
                    .map(|i| Field::new(format!("d{i}"), DataType::Int64, false))
                    .collect(),
            ),
            rows: (0..4).map(|i| vec![ScalarValue::Int64(i); width]).collect(),
        };
        let logical = bind_test_plan(join(groups.clone(), peer, JoinType::Inner));
        let plan = planner.plan(&logical).unwrap();
        assert_eq!(plan.schema(), logical.schema());
        assert!(
            plan.display_tree().contains(order),
            "{}",
            plan.display_tree()
        );
        let (batches, _) = Coordinator::execute(&plan, &config, &catalog).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        rows.sort_by_key(|r| r[0].clone());
        assert_eq!(rows.len(), 4);
        for (key, row) in rows.into_iter().enumerate() {
            assert_eq!(row[0], ScalarValue::Int64(key as i64));
            assert_eq!(row[1], ScalarValue::Int64(50));
            assert!(row[2..].iter().all(|v| v == &row[0]));
        }
    }
}

#[test]
fn cold_broadcast_admission_uses_decoded_width_for_variable_projections() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let catalog = HashMap::from([(
        "t".into(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let spec = TableScanSpec::new("t", schema);
    let cold = size::PlanSizer::new(&catalog).scan(&spec, &[]);
    assert!(cold.est_bytes >= 12_000_000);
    assert!(cold.broadcast_bytes > 64 * 1024 * 1024);
    let batch = RowVector::new(
        Arc::new(spec.schema.clone()),
        vec![goose_vector::Vector::new_constant(
            ScalarValue::Utf8("hot".into()),
            10_000,
        )],
    )
    .unwrap();
    let expected = batch.column(0).decoded_bytes() as u64;
    let source = goose_vector::MemoryTableSource::new("t", spec.schema.clone(), vec![batch]);
    let resident = HashMap::from([("t".into(), Arc::new(source) as Arc<dyn TableSource>)]);
    assert_eq!(
        size::PlanSizer::new(&resident)
            .scan(&spec, &[])
            .broadcast_bytes,
        expected
    );
}

#[test]
fn catalog_statistics_retain_join_preferences_and_explicit_broadcast_limit() {
    struct Empty;
    impl goose_ir::StatisticsProvider for Empty {
        fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
            None
        }
    }
    let catalog = HashMap::new();
    let plan = bind_test_plan(join(
        values("a", &[1]),
        values("b", &[1, 2, 3, 4]),
        JoinType::Inner,
    ));
    let local = ExecutionConfig::default();
    let cold = PhysicalPlanner::new(&local, &catalog).plan(&plan).unwrap();
    let empty = PhysicalPlanner::new_with_stats(&local, &catalog, Some(&Empty))
        .plan(&plan)
        .unwrap();
    assert_eq!(cold.display_tree(), empty.display_tree());
    let mut distributed =
        local.with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 });
    distributed.broadcast_threshold_bytes = 7;
    assert!(
        !PhysicalPlanner::new(&distributed, &catalog)
            .plan(&plan)
            .unwrap()
            .display_tree()
            .contains("Broadcast")
    );
}

#[test]
fn explain_compares_required_order_and_distributed_join_properties() {
    let catalog = HashMap::new();
    let cfg = ExecutionConfig::default();
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let keys = vec![SortExpr::new(col("k"), true, false)];
    let inner = L::Limit {
        input: Box::new(L::Sort {
            input: Box::new(values("k", &[4, 1, 2])),
            exprs: keys.clone(),
        }),
        skip: 0,
        fetch: Some(3),
    };
    let ordered = bind_test_plan(L::Limit {
        input: Box::new(L::Sort {
            input: Box::new(inner),
            exprs: keys,
        }),
        skip: 0,
        fetch: Some(1),
    });
    let trace = planner.explain_for_workers(&ordered, 1).unwrap();
    assert!(
        trace.contains("-> OrderedLimit") && trace.contains("-> BoundedHeap"),
        "{trace}"
    );

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let chain = bind_test_plan(join(
        join(values("a", &[1, 2]), values("b", &[1]), JoinType::Inner),
        values("c", &[1, 2, 3]),
        JoinType::Inner,
    ));
    let trace = planner.explain_for_workers(&chain, 4).unwrap();
    assert_eq!(
        trace.matches("join distribution (exchange bytes)").count(),
        2,
        "{trace}"
    );
    assert!(trace.contains("BroadcastRight=") && trace.contains("Repartition="));
}

#[test]
fn grouped_join_compares_parent_key_partition_with_natural_grouping() {
    let schema = fields(&["k", "v"]);
    let catalog = HashMap::from([(
        "t".into(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let grouped = L::Aggregate {
        input: Box::new(L::TableScan(TableScanSpec::new("t", schema.clone()))),
        group_exprs: vec![col("k"), col("v")],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema,
    };
    let mut cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg.broadcast_threshold_bytes = 0;
    let logical = bind_test_plan(join(grouped, values("fk", &[1, 2]), JoinType::Inner));
    let explain = PhysicalPlanner::new(&cfg, &catalog)
        .explain_for_workers(&logical, 4)
        .unwrap();
    assert!(explain.contains("-> JoinKeyGrouping"), "{explain}");
    assert_eq!(
        explain.matches("ShuffleExchangeExec: Hash").count(),
        2,
        "{explain}"
    );
}

#[test]
fn physical_order_requires_exposed_key_prefix_and_reestablishes_after_gather() {
    let base_schema = fields(&["a", "b"]).with_global_ids();
    let (ca, cb) = (col_ref(base_schema.field(0)), col_ref(base_schema.field(1)));
    let keys = vec![
        SortExpr::new(ca.clone(), true, false),
        SortExpr::new(cb.clone(), false, true),
    ];
    let base = PhysicalPlan::Values {
        schema: base_schema,
        rows: vec![],
    };
    let sorted = base.clone().require_order(&keys);
    let proj_schema = fields(&["b", "x"]).with_global_ids();
    let (pb, px) = (col_ref(proj_schema.field(0)), col_ref(proj_schema.field(1)));
    let mut project = PhysicalPlan::Project {
        input: Box::new(sorted.clone()),
        exprs: vec![cb, ca],
        schema: proj_schema,
    };
    assert!(project.ordered_on(&[
        SortExpr::new(px.clone(), true, false),
        SortExpr::new(pb.clone(), false, true),
    ]));
    assert!(project.ordered_on(&[SortExpr::new(px.clone(), true, false)]));
    assert!(!project.ordered_on(&[SortExpr::new(pb.clone(), false, true)]));
    assert!(!project.ordered_on(&[SortExpr::new(px.clone(), true, true)]));
    assert!(!project.ordered_on(&[SortExpr::new(px, false, false)]));
    if let PhysicalPlan::Project { exprs, .. } = &mut project {
        exprs[1] = lit(99i64);
    }
    assert!(project.produces_ordered_rows());
    assert!(!project.ordered_on(&[SortExpr::new(pb, false, true)]));
    let computed = base.require_order(&[SortExpr::new(lit(8i64), true, false)]);
    assert!(computed.produces_ordered_rows());
    assert!(!computed.ordered_on(&keys));
    let exchange = PhysicalPlan::Exchange {
        input: Box::new(sorted),
        partitioning: Partitioning::Single,
    };
    assert!(!exchange.produces_ordered_rows());
    assert!(matches!(
        exchange.require_order(&keys),
        PhysicalPlan::Sort { .. }
    ));

    let by_k = vec![SortExpr::new(col("k"), false, false)];
    let query = bind_test_plan(L::Limit {
        input: Box::new(L::Limit {
            input: Box::new(L::Sort {
                input: Box::new(L::Sort {
                    input: Box::new(values("k", &[2, 7, 1, 9, 5])),
                    exprs: by_k.clone(),
                }),
                exprs: by_k,
            }),
            skip: 0,
            fetch: Some(3),
        }),
        skip: 1,
        fetch: Some(2),
    });
    for mode in [
        ExecutionMode::Local,
        ExecutionMode::DistributedInProcess { num_workers: 3 },
    ] {
        let cfg = ExecutionConfig::default().with_execution_mode(mode);
        let catalog = HashMap::new();
        let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&query).unwrap();
        let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        let result: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        assert_eq!(
            result,
            vec![vec![ScalarValue::Int64(7)], vec![ScalarValue::Int64(5)]],
            "{}",
            plan.display_tree()
        );
    }
}

#[test]
fn global_topn_costs_and_memory_admission_change_implementations_not_rows() {
    let catalog = HashMap::new();
    let keys = vec![SortExpr::new(col("k"), false, false)];
    let nums = [7, 1, 2, 5, 9, 6, 3, 4, 8];
    for (fetch, memory, winner) in [
        (1, None, "PartialThenGather"),
        (5, None, "GatherThenLimit"),
        (5, Some(8 << 20), "PartialThenGather"),
        (12, Some(8 << 20), "GatherThenLimit"),
    ] {
        let cfg = ExecutionConfig {
            memory_limit_bytes: memory,
            ..ExecutionConfig::default()
                .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 })
        };
        let planner = PhysicalPlanner::new(&cfg, &catalog);
        let input = values("k", &nums);
        let query = bind_test_plan(L::Limit {
            input: Box::new(L::Sort {
                input: Box::new(input),
                exprs: keys.clone(),
            }),
            skip: 0,
            fetch: Some(fetch),
        });
        let (plan, choices) = planner.plan_with_choices(&query, 3, true).unwrap();
        let trace = choices.join("\n");
        let (_, tree_trace) = planner.plan_with_trace(&query, 3).unwrap();
        let tree_str = tree_trace.to_string();
        assert!(
            trace.contains(&format!("-> {winner}"))
                && trace.contains("work=")
                && tree_str.contains("Single(3w)"),
            "choices:\n{trace}\ntree:\n{tree_str}"
        );
        if memory.is_some() && fetch < nums.len() {
            assert!(trace.contains("GatherThenLimit=ineligible"), "{trace}");
        }
        let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
        let got: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
            .collect();
        let expected: Vec<_> = (1..=9)
            .rev()
            .take(fetch)
            .map(|k| vec![ScalarValue::Int64(k)])
            .collect();
        assert_eq!(got, expected);
    }
}

#[test]
fn bounded_property_memo_reuses_proofs_and_falls_back_deterministically() {
    let cfg = ExecutionConfig::default();
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let key = SortExpr::new(col("k"), true, false);
    let top = |fetch| L::Limit {
        input: Box::new(L::Sort {
            input: Box::new(values("k", &[4, 9, 2])),
            exprs: vec![key.clone()],
        }),
        skip: 0,
        fetch: Some(fetch),
    };
    let dup = bind_test_plan(top(1));
    let mut inputs = vec![dup.clone(), dup];
    inputs.extend((2..=18).map(|f| bind_test_plan(top(f))));
    let query = L::Union {
        inputs,
        schema: fields(&["k"]).with_global_ids(),
    };
    let (p, trace) = planner.plan_with_trace(&query, 1).unwrap();
    let repeated = planner.plan_with_trace(&query, 1).unwrap().1;
    assert_eq!(trace.to_string(), repeated.to_string());
    assert!(
        trace.cache_hits >= 1,
        "expected PlanMemo cache reuse on duplicate Union branches:\n{trace}"
    );
    assert!(
        trace.to_string().contains("[CACHE HIT]"),
        "expected [CACHE HIT] in structured physical trace:\n{trace}"
    );
    let (batches, _) = Coordinator::execute(&p, &cfg, &catalog).unwrap();
    let rows: usize = batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(rows, 2 + 2 + 16 * 3);
}

#[test]
fn physical_filter_rows_uses_group_key_ndv_for_final_hash_agg() {
    let schema = fields(&["k", "v"]).with_global_ids();
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("t".into(), Arc::new(Stats(schema.clone())));
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema.clone()),
    };
    let partial_schema = fields(&["key", "key"]).with_global_ids();
    let partial = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(scan),
        group_exprs: vec![col_ref(schema.field(1)), col_ref(schema.field(0))],
        aggr_exprs: vec![],
        mode: HashAggMode::Partial,
        schema: partial_schema.clone(),
        default_key_positions: vec![],
        default_groups: vec![],
    };
    let final_agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(partial),
        group_exprs: vec![col_ref(partial_schema.field(1))],
        aggr_exprs: vec![],
        mode: HashAggMode::Final,
        schema: partial_schema.project(&[1]).unwrap(),
        default_key_positions: vec![],
        default_groups: vec![],
    };
    let est = cardinality::estimated_filter_rows(&final_agg, &catalog).unwrap();
    assert_eq!(est, 100.0);
}

#[test]
fn distinct_set_operations_lower_to_parallel_null_safe_joins_while_bag_ops_stay_setop() {
    use goose_ir::next_column_id;
    let schema = |a: &str, b: &str| {
        Schema::new(vec![
            Field::new(a, DataType::Utf8, true).with_id(next_column_id()),
            Field::new(b, DataType::Int64, true).with_id(next_column_id()),
        ])
    };
    let s1 = schema("l_name", "l_id");
    let s2 = schema("r_name", "r_id");
    let s3 = schema("w_name", "w_id");

    let mk_rows = |rows: &[(&str, i64)]| -> Vec<Vec<ScalarValue>> {
        rows.iter()
            .map(|&(k, v)| vec![ScalarValue::Utf8(k.into()), ScalarValue::Int64(v)])
            .collect()
    };
    let mk_vals = |s: &Schema, rows: &[(&str, i64)]| L::Values {
        schema: s.clone(),
        rows: mk_rows(rows),
    };
    let cfg = ExecutionConfig::default();
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let null_safe_join = |left: L, right: L, join_type: JoinType| {
        let ls = left.schema();
        let rs = right.schema();
        let filter = goose_ir::combine_conjunction(
            ls.fields
                .iter()
                .zip(&rs.fields)
                .map(|(l, r)| goose_ir::binary(col_ref(l), BinaryOp::IsNotDistinctFrom, col_ref(r)))
                .collect(),
        );
        L::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: join_type.into(),
            condition: filter,
            schema: ls,
        }
    };

    // 1. Chained 3-way EXCEPT/INTERSECT desugared to LeftAnti/LeftSemi with null-safe keys
    //    (DS87/DS38 shape): must extract null_equals_null=[true, true] and zero extra post-join
    //    Distinct nodes when left is already distinct.
    for expected_join in [JoinType::LeftAnti, JoinType::LeftSemi] {
        let a = L::distinct(mk_vals(&s1, &[("a", 1), ("a", 1), ("b", 2), ("c", 3)]));
        let b = L::distinct(mk_vals(&s2, &[("b", 2), ("b", 2)]));
        let c = L::distinct(mk_vals(&s3, &[("c", 3), ("c", 3)]));
        let inner = null_safe_join(a, b, expected_join);
        let outer = null_safe_join(inner, c, expected_join);
        let plan = planner.plan(&bind_test_plan(outer)).unwrap();
        let mut joins = 0usize;
        let mut distincts = 0usize;
        let mut aggs = 0usize;
        plan.visit(&mut |node| match node {
            PhysicalPlan::HashJoin {
                join_type,
                null_equals_null,
                ..
            } => {
                assert_eq!(*join_type, expected_join);
                assert_eq!(null_equals_null, &[true, true]);
                joins += 1;
            }
            PhysicalPlan::Distinct { .. } => distincts += 1,
            PhysicalPlan::HashAgg { aggr_exprs, .. } if aggr_exprs.is_empty() => aggs += 1,
            _ => {}
        });
        assert_eq!(
            joins, 2,
            "3-way {expected_join:?} should produce 2 parallel joins"
        );
        assert_eq!(
            (distincts, aggs),
            (0, 3),
            "provably distinct left inputs must not add post-join Distinct"
        );
    }

    // 2. Non-distinct left input with outer distinct Aggregate plans a post-join HashAgg(aggs=[]).
    let non_distinct = L::distinct(null_safe_join(
        mk_vals(&s1, &[("a", 1), ("a", 1), ("b", 2)]),
        mk_vals(&s2, &[("b", 2)]),
        JoinType::LeftAnti,
    ));
    let plan = planner.plan(&bind_test_plan(non_distinct)).unwrap();
    let mut distinct_aggs = 0usize;
    plan.visit(&mut |node| {
        if matches!(node, PhysicalPlan::HashAgg { aggr_exprs, .. } if aggr_exprs.is_empty()) {
            distinct_aggs += 1;
        }
    });
    assert_eq!(distinct_aggs, 1);
}

#[test]
fn lowered_set_operations_handle_nulls_duplicates_empty_left_and_all_null_right() {
    use goose_ir::next_column_id;
    let mk_schema = |a: &str, b: &str| {
        Schema::new(vec![
            Field::new(a, DataType::Utf8, true).with_id(next_column_id()),
            Field::new(b, DataType::Int64, true).with_id(next_column_id()),
        ])
    };
    let row = |s: Option<&str>, v: Option<i64>| {
        vec![
            s.map_or(ScalarValue::Null(DataType::Utf8), |x| {
                ScalarValue::Utf8(x.into())
            }),
            v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
        ]
    };
    let collect_sorted = |batches: Vec<RowVector>| {
        let mut out = Vec::new();
        for b in batches {
            let b = b.compact();
            for r in 0..b.num_rows {
                let c0 = match b.column(0).get_scalar(r) {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Utf8(s) => Some(s),
                    other => panic!("unexpected col0 {other:?}"),
                };
                let c1 = match b.column(1).get_scalar(r) {
                    ScalarValue::Null(_) => None,
                    ScalarValue::Int64(v) => Some(v),
                    other => panic!("unexpected col1 {other:?}"),
                };
                out.push((c0, c1));
            }
        }
        out.sort();
        out
    };

    let modes = [
        ExecutionMode::Local,
        ExecutionMode::DistributedInProcess { num_workers: 4 },
    ];
    let catalog = HashMap::new();

    for mode in modes {
        let cfg = ExecutionConfig::default().with_execution_mode(mode);
        let planner = PhysicalPlanner::new(&cfg, &catalog);

        let run_case = |op: SetOp,
                        left_rows: Vec<Vec<ScalarValue>>,
                        right_rows: Vec<Vec<ScalarValue>>,
                        wrap_distinct: bool| {
            let ls = mk_schema("l_k", "l_v");
            let rs = mk_schema("r_k", "r_v");
            let mut l = L::Values {
                schema: ls.clone(),
                rows: left_rows,
            };
            let mut r = L::Values {
                schema: rs.clone(),
                rows: right_rows,
            };
            if wrap_distinct {
                l = L::distinct(l);
                r = L::distinct(r);
            }
            let join_type = match op {
                SetOp::Intersect => JoinType::LeftSemi,
                SetOp::Except => JoinType::LeftAnti,
            };
            let filter = goose_ir::combine_conjunction(
                ls.fields
                    .iter()
                    .zip(&rs.fields)
                    .map(|(lf, rf)| {
                        goose_ir::binary(col_ref(lf), BinaryOp::IsNotDistinctFrom, col_ref(rf))
                    })
                    .collect(),
            );
            let joined = L::Join {
                left: Box::new(l),
                right: Box::new(r),
                kind: join_type.into(),
                condition: filter,
                schema: ls,
            };
            let logical = if wrap_distinct {
                joined
            } else {
                L::distinct(joined)
            };
            let plan = planner.plan(&bind_test_plan(logical)).unwrap();
            let (batches, _) = Coordinator::execute(&plan, &cfg, &catalog).unwrap();
            collect_sorted(batches)
        };

        // Case 1: NULL == NULL, left duplicates, right duplicates (both raw and Distinct-wrapped).
        for wrap in [false, true] {
            let left = vec![
                row(Some("a"), Some(1)),
                row(Some("a"), Some(1)),
                row(Some("a"), None),
                row(Some("a"), None),
                row(None, Some(2)),
                row(None, None),
                row(None, None),
                row(Some("b"), Some(3)),
            ];
            let right = vec![
                row(Some("a"), None),
                row(Some("a"), None),
                row(None, None),
                row(None, None),
                row(Some("c"), Some(9)),
            ];
            assert_eq!(
                run_case(SetOp::Except, left.clone(), right.clone(), wrap),
                vec![
                    (None, Some(2)),
                    (Some("a".into()), Some(1)),
                    (Some("b".into()), Some(3)),
                ],
                "EXCEPT null/dup mismatch (wrap={wrap})"
            );
            assert_eq!(
                run_case(SetOp::Intersect, left, right, wrap),
                vec![(None, None), (Some("a".into()), None)],
                "INTERSECT null/dup mismatch (wrap={wrap})"
            );
        }

        // Case 2: Empty left input.
        let right_nonempty = vec![row(Some("a"), Some(1)), row(None, None)];
        assert!(run_case(SetOp::Except, vec![], right_nonempty.clone(), false).is_empty());
        assert!(run_case(SetOp::Intersect, vec![], right_nonempty, false).is_empty());

        // Case 3: Right side has ONLY all-NULL keys.
        let left_with_null = vec![
            row(Some("x"), Some(1)),
            row(None, Some(1)),
            row(None, None),
            row(None, None),
        ];
        let left_without_all_null = vec![row(Some("x"), Some(1)), row(None, Some(1))];
        let right_all_null = vec![row(None, None), row(None, None)];
        assert_eq!(
            run_case(
                SetOp::Except,
                left_with_null.clone(),
                right_all_null.clone(),
                false
            ),
            vec![(None, Some(1)), (Some("x".into()), Some(1))]
        );
        assert_eq!(
            run_case(
                SetOp::Intersect,
                left_with_null,
                right_all_null.clone(),
                false
            ),
            vec![(None, None)]
        );
        assert!(
            run_case(
                SetOp::Intersect,
                left_without_all_null,
                right_all_null,
                false
            )
            .is_empty()
        );
    }
}

#[test]
fn lowered_set_operations_spill_under_tight_memory_preserving_null_equality() {
    use goose_ir::next_column_id;
    let dir = std::env::temp_dir().join(format!("goose-setop-spill-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let mk_schema = |a: &str, b: &str| {
        Schema::new(vec![
            Field::new(a, DataType::Utf8, true).with_id(next_column_id()),
            Field::new(b, DataType::Int64, true).with_id(next_column_id()),
        ])
    };
    let make_rows = |range: std::ops::Range<i64>, include_nulls: bool| {
        let mut rows: Vec<Vec<ScalarValue>> = range
            .map(|i| {
                vec![
                    ScalarValue::Utf8(format!("payload-{i:06}-{}", "x".repeat(48))),
                    ScalarValue::Int64(i),
                ]
            })
            .collect();
        if include_nulls {
            rows.push(vec![
                ScalarValue::Null(DataType::Utf8),
                ScalarValue::Null(DataType::Int64),
            ]);
            rows.push(vec![
                ScalarValue::Utf8("null-right-key".into()),
                ScalarValue::Null(DataType::Int64),
            ]);
        }
        rows
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_memory_limit_bytes(Some(512 * 1024));
    let catalog = HashMap::new();
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // Left: 0..2000 + 2 null rows (2002 distinct); Right: 1000..3000 + same 2 null rows (2002
    // rows). EXCEPT => 0..1000 (1000 rows, no null rows); INTERSECT => 1000..2000 + 2 null rows
    // (1002 rows).
    for (op, expected_rows) in [
        (SetOp::Except, make_rows(0..1000, false)),
        (SetOp::Intersect, make_rows(1000..2000, true)),
    ] {
        let ls = mk_schema("lk", "lv");
        let rs = mk_schema("rk", "rv");
        let join_type = match op {
            SetOp::Intersect => JoinType::LeftSemi,
            SetOp::Except => JoinType::LeftAnti,
        };
        let filter = goose_ir::combine_conjunction(
            ls.fields
                .iter()
                .zip(&rs.fields)
                .map(|(lf, rf)| {
                    goose_ir::binary(col_ref(lf), BinaryOp::IsNotDistinctFrom, col_ref(rf))
                })
                .collect(),
        );
        let logical = bind_test_plan(L::Join {
            left: Box::new(L::distinct(L::Values {
                schema: ls.clone(),
                rows: make_rows(0..2000, true),
            })),
            right: Box::new(L::distinct(L::Values {
                schema: rs,
                rows: make_rows(1000..3000, true),
            })),
            kind: join_type.into(),
            condition: filter,
            schema: ls,
        });
        let plan = planner.plan(&logical).unwrap();
        let spill_rt: Arc<dyn goose_vector::SpillRuntime> =
            Arc::new(goose_io::DiskSpillRuntime::new(dir.clone()));
        let ctx =
            crate::engine::ExecutionContext::local(&cfg, &catalog).with_spill_runtime(spill_rt);
        let mut stream = goose_exec::execute_physical_plan_stream(&plan, &ctx).unwrap();
        let mut actual: Vec<Vec<ScalarValue>> = Vec::new();
        for b in stream.by_ref() {
            let b = b.unwrap().compact();
            for r in 0..b.num_rows {
                actual.push(vec![b.column(0).get_scalar(r), b.column(1).get_scalar(r)]);
            }
        }
        let mut expected = expected_rows;
        actual.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        expected.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(actual, expected, "spilled {op:?} result rows mismatch");
        assert!(
            stream.profile().unwrap().aggregate_spilled_bytes() > 0,
            "expected tight 512 KiB pool to exercise Grace spill for {op:?}"
        );
    }
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn tiny_dimension_join_stays_broadcast_across_worker_widths() {
    let catalog = HashMap::new();
    // 25 rows x 5 rows (nation x region shape): without per-worker repartition
    // overhead, build * (w - 1) exceeds lbytes + rbytes at w = 8.
    let nation = L::Values {
        schema: fields(&["k"]).with_global_ids(),
        rows: (0..25).map(|n| vec![ScalarValue::Int64(n)]).collect(),
    };
    let region = L::Values {
        schema: fields(&["k"]).with_global_ids(),
        rows: [0, 1, 2, 3, 4]
            .into_iter()
            .map(|n| vec![ScalarValue::Int64(n)])
            .collect(),
    };
    let logical = bind_test_plan(join(nation, region, JoinType::Inner));
    for num_workers in [2, 4, 8, 16, 64] {
        let cfg = ExecutionConfig::default()
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers });
        let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
        let tree = plan.display_tree();
        assert_eq!(
            tree.matches("ShuffleExchangeExec: Broadcast").count(),
            1,
            "expected Broadcast at {num_workers}w:\n{tree}"
        );
        assert_eq!(
            tree.matches("ShuffleExchangeExec: Hash").count(),
            0,
            "unexpected Hash repartition at {num_workers}w:\n{tree}"
        );
    }
    // Disabling broadcast still forces hash repartition.
    let mut no_bcast = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    no_bcast.broadcast_threshold_bytes = 0;
    let plan = PhysicalPlanner::new(&no_bcast, &catalog)
        .plan(&logical)
        .unwrap();
    let tree = plan.display_tree();
    assert_eq!(tree.matches("ShuffleExchangeExec: Broadcast").count(), 0);
    assert_eq!(tree.matches("ShuffleExchangeExec: Hash").count(), 2);
}

struct MockTable {
    name: &'static str,
    schema: Schema,
    rows: u64,
    bytes: u64,
    ndvs: Vec<(&'static str, u64)>,
    eq_rows: Vec<(&'static str, f64)>,
}

impl TableSource for MockTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        Some(goose_ir::stats::Estimate::Exact {
            value: self.rows,
            source: goose_ir::stats::Provenance::Unspecified,
        })
    }
    fn distinct_estimate(&self, col: &str) -> Option<goose_ir::stats::Estimate<u64>> {
        self.ndvs
            .iter()
            .find(|(c, _)| *c == col)
            .map(|(_, n)| goose_ir::stats::Estimate::Point {
                value: *n,
                source: goose_ir::stats::Provenance::Unspecified,
            })
    }
    fn estimated_equality_rows(&self, col: &str, _: &ScalarValue) -> Option<f64> {
        self.eq_rows
            .iter()
            .find(|(c, _)| *c == col)
            .map(|(_, n)| *n)
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        Some(self.bytes)
    }
    fn plan_morsels(
        &self,
        _: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
        unreachable!()
    }
    fn read_morsel(
        &self,
        _: &IoMorsel,
        _: usize,
    ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
        unreachable!()
    }
}

#[test]
fn filtered_superset_pk_join_does_not_broadcast_while_base_scan_broadcasts() {
    let sales_schema = fields(&["ss_date_sk", "ss_cust_sk", "ss_item_sk"]);
    let date_schema = fields(&["d_date_sk", "d_year"]);
    let cust_schema = fields(&["c_cust_sk", "c_flag"]);
    let item_schema = fields(&["i_item_sk", "i_cat"]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "sales".into(),
            Arc::new(MockTable {
                name: "sales",
                schema: sales_schema.clone(),
                rows: 288_000_000,
                bytes: 6_900_000_000,
                ndvs: vec![
                    ("ss_date_sk", 1_823),
                    ("ss_cust_sk", 2_000_000),
                    ("ss_item_sk", 204_000),
                ],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "date_dim".into(),
            Arc::new(MockTable {
                name: "date_dim",
                schema: date_schema.clone(),
                rows: 73_049,
                bytes: 1_200_000,
                ndvs: vec![("d_date_sk", 73_049), ("d_year", 200)],
                eq_rows: vec![("d_year", 365.0)],
            }) as Arc<dyn TableSource>,
        ),
        (
            "customer".into(),
            Arc::new(MockTable {
                name: "customer",
                schema: cust_schema.clone(),
                rows: 2_000_000,
                bytes: 48_000_000,
                ndvs: vec![("c_cust_sk", 2_000_000)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "item".into(),
            Arc::new(MockTable {
                name: "item",
                schema: item_schema.clone(),
                rows: 204_000,
                bytes: 18_000_000,
                ndvs: vec![("i_item_sk", 204_000)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
    ]);

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // (sales JOIN filtered(date_dim)) JOIN customer: sales x date_dim estimates ~57.6M rows
    // (~920 MiB), so only date_dim broadcasts; the outer customer join hash-repartitions.
    let mut date_scan = TableScanSpec::new("date_dim", date_schema.clone());
    date_scan.filters.push(goose_ir::binary(
        col("d_year"),
        goose_ir::BinaryOp::Eq,
        lit(2000i64),
    ));
    let sales_scan = L::TableScan(TableScanSpec::new("sales", sales_schema.clone()));
    let sales_date_schema = Schema::new(
        sales_schema
            .fields
            .iter()
            .chain(date_schema.fields.iter())
            .cloned()
            .collect(),
    );
    let sales_date = L::Join {
        left: Box::new(sales_scan.clone()),
        right: Box::new(L::TableScan(date_scan)),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("ss_date_sk").eq(col("d_date_sk"))),
        schema: sales_date_schema.clone(),
    };
    let outer_schema = Schema::new(
        sales_date_schema
            .fields
            .iter()
            .chain(cust_schema.fields.iter())
            .cloned()
            .collect(),
    );
    let outer = L::Join {
        left: Box::new(sales_date),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "customer",
            cust_schema.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("ss_cust_sk").eq(col("c_cust_sk"))),
        schema: outer_schema,
    };
    let plan = planner.plan(&bind_test_plan(outer)).unwrap();
    let tree = plan.display_tree();
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Broadcast").count(),
        1,
        "only date_dim should broadcast, never (sales x date_dim):\n{tree}"
    );
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash").count(),
        2,
        "outer customer join should hash-repartition both sides:\n{tree}"
    );

    // Direct 18 MiB base scan (`item`) still broadcasts under the 32 MiB threshold.
    let item_join_schema = Schema::new(
        sales_schema
            .fields
            .iter()
            .chain(item_schema.fields.iter())
            .cloned()
            .collect(),
    );
    let item_join = L::Join {
        left: Box::new(sales_scan),
        right: Box::new(L::TableScan(TableScanSpec::new("item", item_schema))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("ss_item_sk").eq(col("i_item_sk"))),
        schema: item_join_schema,
    };
    let item_tree = planner
        .plan(&bind_test_plan(item_join))
        .unwrap()
        .display_tree();
    assert_eq!(
        item_tree.matches("ShuffleExchangeExec: Broadcast").count(),
        1,
        "expected 18 MiB base scan `item` to broadcast:\n{item_tree}"
    );
}

#[test]
fn multi_key_join_aligns_on_preferred_high_ndv_subset_and_elides_agg_exchange() {
    let sales_schema = fields(&["ss_ticket", "ss_item", "ss_cust", "ss_year", "ss_qty"]);
    let ret_schema = fields(&["sr_ticket", "sr_item", "sr_year"]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "sales".into(),
            Arc::new(MockTable {
                name: "sales",
                schema: sales_schema.clone(),
                rows: 100_000_000,
                bytes: 4_000_000_000,
                ndvs: vec![
                    ("ss_ticket", 24_000_000),
                    ("ss_item", 204_000),
                    ("ss_cust", 2_000_000),
                    ("ss_year", 5),
                    ("ss_qty", 100),
                ],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "returns".into(),
            Arc::new(MockTable {
                name: "returns",
                schema: ret_schema.clone(),
                rows: 20_000_000,
                bytes: 480_000_000,
                ndvs: vec![
                    ("sr_ticket", 17_000_000),
                    ("sr_item", 204_000),
                    ("sr_year", 5),
                ],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
    ]);

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    // High-NDV shared key `ss_item` (204K >= 64): LeftAnti hashes on `[ss_item]` / `[sr_item]`
    // and downstream Aggregate runs as `HashAggExec (Single)` with zero Partial / Exchange.
    let anti = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "sales",
            sales_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "returns",
            ret_schema.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
        condition: Some(
            col("ss_ticket")
                .eq(col("sr_ticket"))
                .and(col("ss_item").eq(col("sr_item"))),
        ),
        schema: sales_schema.clone(),
    };
    let agg_schema = Schema::new(vec![
        Field::new("ss_year", DataType::Int64, false),
        Field::new("ss_item", DataType::Int64, false),
        Field::new("ss_cust", DataType::Int64, false),
        Field::new("total_qty", DataType::Int64, true),
    ]);
    let agg = L::Aggregate {
        input: Box::new(anti),
        group_exprs: vec![col("ss_year"), col("ss_item"), col("ss_cust")],
        aggr_exprs: vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Sum,
            args: vec![col("ss_qty")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: agg_schema.clone(),
    };
    let tree = planner.plan(&bind_test_plan(agg)).unwrap().display_tree();
    assert!(
        tree.contains("HashAggExec (Single)"),
        "expected co-located Single HashAgg:\n{tree}"
    );
    assert!(
        !tree.contains("HashAggExec (Partial)"),
        "unexpected Partial HashAgg:\n{tree}"
    );
    assert!(
        tree.contains("ShuffleExchangeExec: Hash([ss_item], 8)")
            && tree.contains("ShuffleExchangeExec: Hash([sr_item], 8)"),
        "expected join to align on high-NDV subset [item]:\n{tree}"
    );

    // Negative guard: low-NDV shared key `ss_year` (NDV=5 < 64) must NOT be chosen as a subset.
    let low_ndv_anti = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "sales",
            sales_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new("returns", ret_schema))),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftAnti),
        condition: Some(
            col("ss_ticket")
                .eq(col("sr_ticket"))
                .and(col("ss_year").eq(col("sr_year"))),
        ),
        schema: sales_schema,
    };
    let low_ndv_agg = L::Aggregate {
        input: Box::new(low_ndv_anti),
        group_exprs: vec![col("ss_year"), col("ss_item"), col("ss_cust")],
        aggr_exprs: vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Sum,
            args: vec![col("ss_qty")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: agg_schema,
    };
    let low_tree = planner
        .plan(&bind_test_plan(low_ndv_agg))
        .unwrap()
        .display_tree();
    assert!(
        low_tree.contains("ShuffleExchangeExec: Hash([ss_ticket, ss_year], 8)"),
        "low-NDV key must not be used as join hash subset:\n{low_tree}"
    );
    assert!(
        low_tree.contains("HashAggExec (Partial)"),
        "expected two-phase agg when join cannot safely align on low-NDV key:\n{low_tree}"
    );
}

#[test]
fn shared_cte_union_infers_join_key_preference_and_colocates_self_join() {
    let sales_schema = Schema::new(vec![
        Field::new("s_cid", DataType::Utf8, false),
        Field::new("s_year", DataType::Int64, false),
        Field::new("s_amt", DataType::Int64, false),
    ]);
    let web_schema = Schema::new(vec![
        Field::new("w_cid", DataType::Utf8, false),
        Field::new("w_year", DataType::Int64, false),
        Field::new("w_amt", DataType::Int64, false),
    ]);
    // Intentionally omit `distinct_estimate` for Utf8 `s_cid` / `w_cid` to exercise
    // the table-row sqrt fallback in `preferred_key_domain`.
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "sales".into(),
            Arc::new(MockTable {
                name: "sales",
                schema: sales_schema.clone(),
                rows: 20_000_000,
                bytes: 800_000_000,
                ndvs: vec![("s_year", 5)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "web".into(),
            Arc::new(MockTable {
                name: "web",
                schema: web_schema.clone(),
                rows: 10_000_000,
                bytes: 400_000_000,
                ndvs: vec![("w_year", 5)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
    ]);

    let make_branch = |table: &str, sc: &Schema, cid: &str, yr: &str, amt: &str| {
        let out = Schema::new(vec![
            Field::new("cid", DataType::Utf8, false),
            Field::new("yr", DataType::Int64, false),
            Field::new("total", DataType::Int64, true),
        ]);
        L::Aggregate {
            input: Box::new(L::TableScan(TableScanSpec::new(table, sc.clone()))),
            group_exprs: vec![col(cid), col(yr)],
            aggr_exprs: vec![Expr::Aggregate {
                func: goose_ir::AggFunc::Sum,
                args: vec![col(amt)],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            }],
            grouping_sets: vec![],
            default_groups: vec![],
            schema: out,
        }
    };

    let cte_schema = Schema::new(vec![
        Field::new("cid", DataType::Utf8, false),
        Field::new("yr", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]);
    let cte_plan = L::Union {
        inputs: vec![
            make_branch("sales", &sales_schema, "s_cid", "s_year", "s_amt"),
            make_branch("web", &web_schema, "w_cid", "w_year", "w_amt"),
        ],
        schema: cte_schema.clone(),
    };
    let ref_a = L::Filter {
        input: Box::new(L::CteRef {
            id: 1,
            schema: cte_schema.with_qualifier("a"),
        }),
        predicate: goose_ir::binary(col("yr"), goose_ir::BinaryOp::Eq, lit(2001i64)),
    };
    let ref_b = L::Filter {
        input: Box::new(L::CteRef {
            id: 1,
            schema: cte_schema.with_qualifier("b"),
        }),
        predicate: goose_ir::binary(col("yr"), goose_ir::BinaryOp::Eq, lit(2002i64)),
    };
    let body_schema = Schema::new(
        cte_schema
            .with_qualifier("a")
            .fields
            .into_iter()
            .chain(cte_schema.with_qualifier("b").fields)
            .collect(),
    );
    let logical = L::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            plan: cte_plan,
            materialized: false,
        }],
        body: Box::new(L::Join {
            left: Box::new(ref_a),
            right: Box::new(ref_b),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(
                goose_ir::qualified_col("a", "cid").eq(goose_ir::qualified_col("b", "cid")),
            ),
            schema: body_schema,
        }),
    };

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let plan = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&bind_test_plan(logical))
        .unwrap();
    let tree = plan.display_tree();
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash([s_cid], 8)")
            .count()
            + tree
                .matches("ShuffleExchangeExec: Hash([w_cid], 8)")
                .count(),
        2,
        "expected both CTE Union branches to hash on single join key cid:\n{tree}"
    );
    // Body self-join must require zero extra exchanges beyond the 2 inside the CTE.
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash").count(),
        2,
        "expected zero exchanges on co-located CTE self-join in Body:\n{tree}"
    );
}

#[test]
fn window_preference_cache_respects_partial_exchange_size() {
    let schema = fields(&["k", "v"]);
    let source = Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>;
    let catalog = HashMap::from([("t".into(), source)]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);
    let input = bind_test_plan(join(
        L::TableScan(TableScanSpec::new("t", schema)),
        values("j", &(0..100).collect::<Vec<_>>()),
        JoinType::Inner,
    ));
    let window = |limit| {
        let mut schema = input.schema();
        let rank = goose_ir::WindowExpr {
            func: goose_ir::WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col_ref(schema.field(0))],
            order_by: vec![SortExpr::new(col_ref(schema.field(1)), true, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let field = rank.field("rn", &schema).unwrap().with_id(next_column_id());
        schema.fields.push(field);
        L::Window {
            input: Box::new(input.clone()),
            window_exprs: vec![rank],
            partition_limit: Some(limit),
            schema,
        }
    };
    // Same join and partition key, different amounts of data left after local Top-K.
    let branches = [window(1), window(100_000)];
    let standalone = branches
        .each_ref()
        .map(|p| planner.plan(p).unwrap().display_tree());
    assert_eq!(
        standalone.each_ref().map(|tree| tree.contains("Broadcast")),
        [true, false],
        "{standalone:#?}"
    );
    for order in [[0, 1], [1, 0]] {
        let union = L::Union {
            inputs: order.map(|i| branches[i].clone()).into(),
            schema: branches[0].schema(),
        };
        let PhysicalPlan::Union { inputs, .. } = planner.plan(&union).unwrap() else {
            panic!("expected union");
        };
        for (branch, i) in inputs.iter().zip(order) {
            assert_eq!(branch.display_tree(), standalone[i]);
        }
    }
}

#[test]
fn window_partition_limit_pushes_partial_prefix_before_exchange() {
    let schema = fields(&["cat", "score"]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "t".into(),
        Arc::new(MockTable {
            name: "t",
            schema: schema.clone(),
            rows: 1_000_000,
            bytes: 16_000_000,
            ndvs: vec![("cat", 10), ("score", 100_000)],
            eq_rows: vec![],
        }) as Arc<dyn TableSource>,
    )]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let planner = PhysicalPlanner::new(&cfg, &catalog);

    let rank_expr = goose_ir::WindowExpr {
        func: goose_ir::WindowFunc::Rank,
        args: vec![],
        partition_by: vec![col("cat")],
        order_by: vec![goose_ir::SortExpr::new(col("score"), false, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let out_schema = goose_ir::WindowExpr::stage_schema(
        std::slice::from_ref(&rank_expr),
        &["rk"],
        Some(10),
        &schema,
    )
    .unwrap();
    let scan = L::TableScan(TableScanSpec::new("t", schema.clone()));

    // Positive: bounded ranking window over unpartitioned input pushes WindowExec (Partial).
    let bounded = L::Window {
        input: Box::new(scan.clone()),
        window_exprs: vec![rank_expr.clone()],
        partition_limit: Some(10),
        schema: out_schema.clone(),
    };
    let tree = planner
        .plan(&bind_test_plan(bounded))
        .unwrap()
        .display_tree();
    assert!(
        tree.contains("WindowExec (Partial)")
            && tree.contains("ShuffleExchangeExec: Hash([cat], 8)"),
        "expected pre-exchange partial window prefix:\n{tree}"
    );
    assert!(
        tree.find("ShuffleExchangeExec: Hash([cat], 8)").unwrap()
            < tree.find("WindowExec (Partial)").unwrap(),
        "partial window must sit below exchange:\n{tree}"
    );

    // Negative 1: unbounded window must not insert partial window.
    let unbounded = L::Window {
        input: Box::new(scan.clone()),
        window_exprs: vec![rank_expr.clone()],
        partition_limit: None,
        schema: out_schema.clone(),
    };
    let unbounded_tree = planner
        .plan(&bind_test_plan(unbounded))
        .unwrap()
        .display_tree();
    assert!(
        !unbounded_tree.contains("WindowExec (Partial)"),
        "unbounded window must not push partial window:\n{unbounded_tree}"
    );

    // Negative 2: mixed rank + aggregate window stage must not push partial window.
    let sum_win = goose_ir::WindowExpr {
        func: goose_ir::WindowFunc::Sum,
        args: vec![col("score")],
        partition_by: vec![col("cat")],
        order_by: vec![goose_ir::SortExpr::new(col("score"), false, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let mixed_exprs = vec![rank_expr, sum_win];
    let mixed_schema =
        goose_ir::WindowExpr::stage_schema(&mixed_exprs, &["rk", "running_sum"], Some(10), &schema)
            .unwrap();
    let mixed = L::Window {
        input: Box::new(scan),
        window_exprs: mixed_exprs,
        partition_limit: Some(10),
        schema: mixed_schema,
    };
    let mixed_tree = planner.plan(&bind_test_plan(mixed)).unwrap().display_tree();
    assert!(
        !mixed_tree.contains("WindowExec (Partial)"),
        "non-rank window stage must not push partial window:\n{mixed_tree}"
    );
}

#[test]
fn distributed_prefix_rollup_splits_lower_rollup_from_upper_final_merge() {
    let base_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
        Field::new("k3", DataType::Int64, true),
        Field::new("k4", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "fact".into(),
        Arc::new(MockTable {
            name: "fact",
            schema: base_schema.clone(),
            rows: 50_000_000,
            bytes: 2_400_000_000,
            ndvs: vec![
                ("k0", 10),
                ("k1", 200),
                ("k2", 2_000),
                ("k3", 50_000),
                ("k4", 500_000),
            ],
            eq_rows: vec![],
        }) as Arc<dyn TableSource>,
    )]);
    let out_schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
        Field::new("k3", DataType::Int64, true),
        Field::new("k4", DataType::Int64, true),
        Field::new("gid", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]);
    let agg = L::Aggregate {
        input: Box::new(L::TableScan(TableScanSpec::new("fact", base_schema))),
        group_exprs: vec![col("k0"), col("k1"), col("k2"), col("k3"), col("k4")],
        grouping_sets: vec![
            goose_ir::GroupingSet {
                id: 0,
                keys: vec![0, 1, 2, 3, 4],
            },
            goose_ir::GroupingSet {
                id: 1,
                keys: vec![0, 1, 2, 3],
            },
            goose_ir::GroupingSet {
                id: 2,
                keys: vec![0, 1, 2],
            },
            goose_ir::GroupingSet {
                id: 3,
                keys: vec![0, 1],
            },
            goose_ir::GroupingSet {
                id: 4,
                keys: vec![0],
            },
            goose_ir::GroupingSet {
                id: 5,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![Expr::Aggregate {
            func: goose_ir::AggFunc::Sum,
            args: vec![col("v")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        default_groups: vec![vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(5),
        ]],
        schema: out_schema,
    };

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let plan = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&bind_test_plan(agg.clone()))
        .unwrap();
    let tree = plan.display_tree();
    assert!(
        tree.contains("WithCtesExec")
            && tree.contains("UnionExec")
            && tree.contains("HashAggExec (Rollup):")
            && tree.contains("ExpandExec: 2 grouping sets")
            && tree.contains("ExpandExec: 4 grouping sets")
            && tree.contains("ShuffleExchangeExec: Hash([k0, k1, k2, k3], 8)"),
        "expected balanced split distributed prefix rollup on [k0, k1, k2, k3]:\n{tree}"
    );

    // Wrapping the same ROLLUP in a bounded ranking Window switches to single-pass
    // RollupPrunedPartial with zero SharedCte / Union and co-located Stage-6 Final+Window.
    let ranked_plan = |input: L, key: &str, score: &str| {
        let rank = Field::new("rk", DataType::Int64, false);
        let win = L::Window {
            schema: input.schema().merge(&Schema::new(vec![rank])),
            input: Box::new(input),
            window_exprs: vec![goose_ir::WindowExpr {
                func: goose_ir::WindowFunc::Rank,
                args: vec![],
                partition_by: vec![col(key)],
                order_by: vec![SortExpr::new(col(score), false, false)],
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            }],
            partition_limit: Some(5),
        };
        PhysicalPlanner::new(&cfg, &catalog)
            .plan(&bind_test_plan(win))
            .unwrap()
            .display_tree()
    };
    let pruned_tree = ranked_plan(agg.clone(), "k0", "total");
    assert!(
        !pruned_tree.contains("WithCtesExec")
            && !pruned_tree.contains("CteRefExec")
            && !pruned_tree.contains("UnionExec")
            && !pruned_tree.contains("WindowExec (Partial)")
            && pruned_tree.contains("HashAggExec (RollupPrunedPartial):")
            && pruned_tree.contains("ShuffleExchangeExec: Hash([k0, k1, k2, k3], 8)")
            && pruned_tree.contains("ShuffleExchangeExec: Hash([k0], 8)")
            && pruned_tree.contains("HashAggExec (Final):"),
        "expected single-pass pruned partial rollup without SharedCte:\n{pruned_tree}"
    );

    // Reorder and rename both keys. A fallible extra expression must still
    // run for every group, even if its row ranks below the window limit.
    for fallible in [false, true] {
        let mut exprs = vec![col("total"), col("k0")];
        let mut fields = vec![
            Field::nullable("score", DataType::Int64),
            Field::nullable("region", DataType::Int64),
        ];
        if fallible {
            exprs.push(goose_ir::binary(
                Expr::Literal(ScalarValue::Int64(100)),
                goose_ir::BinaryOp::Div,
                col("total"),
            ));
            fields.push(Field::nullable("ratio", DataType::Float64));
        }
        let project = L::Project {
            input: Box::new(agg.clone()),
            exprs,
            schema: Schema::new(fields),
        };
        let tree = ranked_plan(project, "region", "score");
        assert_eq!(
            tree.contains("HashAggExec (RollupPrunedPartial):"),
            !fallible,
            "fallible={fallible}\n{tree}"
        );
    }
}

#[test]
fn distributed_mixed_and_multi_distinct_aggregates_use_three_stage_plan() {
    let table_schema = Schema::new(vec![
        Field::new("grp", DataType::Int64, true),
        Field::new("p0", DataType::Decimal(7, 2), true),
        Field::new("p1", DataType::Decimal(7, 2), true),
        Field::new("tag", DataType::Utf8, true),
    ]);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "t".to_string(),
        Arc::new(MockTable {
            name: "t",
            schema: table_schema.clone(),
            rows: 20_000_000,
            bytes: 1_000_000_000,
            ndvs: vec![("grp", 100), ("p0", 1_000), ("p1", 1_000), ("tag", 500)],
            eq_rows: vec![],
        }) as Arc<dyn TableSource>,
    )]);
    let scan = L::TableScan(TableScanSpec::new("t", table_schema));

    // Both arguments have low NDV. Only one exceeds the pair threshold across groups,
    // and grouped COUNT(DISTINCT) only decomposes locally when raw-input + distinct-set
    // pressure reaches a quarter of the bounded memory pool.
    let pressured = Some(3 << 30);
    let ample = Some(16 << 30);
    for (arg, limit, pairs) in [
        ("tag", pressured, false),
        ("p0", pressured, true),
        ("p0", ample, false),
        ("p0", None, false),
    ] {
        let agg = L::Aggregate {
            input: Box::new(scan.clone()),
            group_exprs: vec![col("grp")],
            aggr_exprs: vec![goose_ir::count_distinct(col(arg))],
            grouping_sets: vec![],
            default_groups: vec![],
            schema: fields(&["grp", "n"]),
        };
        let cfg = ExecutionConfig::default().with_memory_limit_bytes(limit);
        let plan = PhysicalPlanner::new(&cfg, &catalog)
            .plan(&bind_test_plan(agg))
            .unwrap();
        assert_eq!(plan.display_tree().contains("aggs=[]"), pairs);
    }

    // 1. Global multi-DISTINCT + mixed AVG/COUNT (DS28 shape): must NOT gather raw rows via
    //    `HashAggExec (Single) <- ShuffleExchangeExec: Single`.
    let out_schema = Schema::new(vec![
        Field::new("avg0", DataType::Float64, true),
        Field::new("cnt0", DataType::Int64, false),
        Field::new("cd0", DataType::Int64, false),
        Field::new("cd1", DataType::Int64, false),
        Field::new("cd_tag", DataType::Int64, false),
    ]);
    let agg = L::Aggregate {
        input: Box::new(scan.clone()),
        group_exprs: vec![],
        aggr_exprs: vec![
            Expr::Aggregate {
                func: goose_ir::AggFunc::Avg,
                args: vec![col("p0")],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Float64,
                ignore_nulls: false,
                limit: None,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("p0")],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("p0")],
                distinct: true,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("p1")],
                distinct: true,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("tag")],
                distinct: true,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            },
        ],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: out_schema,
    };

    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 8 });
    let plan = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&bind_test_plan(agg.clone()))
        .unwrap();
    let tree = plan.display_tree();
    assert!(
        !tree.contains("HashAggExec (Single)")
            && tree.contains("ExpandExec: 4 grouping sets")
            && tree.contains("FilterExec:")
            && tree.contains("HashAggExec (Partial):")
            && tree.contains("ShuffleExchangeExec: Hash(")
            && tree.contains("HashAggExec (Final):")
            && tree.contains("ProjectExec:"),
        "expected three-stage distributed distinct plan without HashAgg(Single):\n{tree}"
    );

    // 2. Grouped mixed DISTINCT + COUNT(*) (with non-empty GROUP BY): no COALESCE wrapper needed,
    //    no HashAgg(Single), final hash partitioned by `grp`.
    let grp_out = Schema::new(vec![
        Field::new("grp", DataType::Int64, true),
        Field::new("cnt_all", DataType::Int64, false),
        Field::new("cd0", DataType::Int64, false),
    ]);
    let grp_agg = L::Aggregate {
        input: Box::new(scan),
        group_exprs: vec![col("grp")],
        aggr_exprs: vec![
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            },
            Expr::Aggregate {
                func: goose_ir::AggFunc::Count,
                args: vec![col("p0")],
                distinct: true,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            },
        ],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: grp_out,
    };
    let grp_plan = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&bind_test_plan(grp_agg))
        .unwrap();
    let grp_tree = grp_plan.display_tree();
    assert!(
        !grp_tree.contains("HashAggExec (Single)")
            && !grp_tree.contains("ShuffleExchangeExec: Single")
            && grp_tree.contains("ExpandExec: 2 grouping sets")
            && grp_tree.contains("HashAggExec (Partial):")
            && grp_tree.contains("HashAggExec (Final):"),
        "expected grouped three-stage distributed distinct plan:\n{grp_tree}"
    );
}

#[test]
fn single_node_multi_distinct_expands_only_for_many_keys_or_tight_memory() {
    let plan_selects_expand = |ndvs: Vec<(&'static str, u64)>, limit: Option<usize>| {
        let table_schema = fields(&["a", "b"]);
        let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
            "t".to_string(),
            Arc::new(MockTable {
                name: "t",
                schema: table_schema.clone(),
                rows: 1_000_000,
                bytes: 16_000_000,
                ndvs,
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        )]);
        let agg = L::Aggregate {
            input: Box::new(L::TableScan(TableScanSpec::new("t", table_schema))),
            group_exprs: vec![],
            aggr_exprs: vec![
                goose_ir::count_distinct(col("a")),
                goose_ir::count_distinct(col("b")),
            ],
            grouping_sets: vec![],
            default_groups: vec![],
            schema: fields(&["na", "nb"]),
        };
        let cfg = ExecutionConfig::default().with_memory_limit_bytes(limit);
        let plan = PhysicalPlanner::new(&cfg, &catalog)
            .plan(&bind_test_plan(agg))
            .unwrap();
        let selected = cfg
            .fast_paths
            .selections()
            .count(FastPath::AggDistributedDistinct)
            > 0;
        assert_eq!(plan.display_tree().contains("Expand"), selected);
        selected
    };
    let low = || vec![("a", 200), ("b", 200)];
    let ample = Some(16 << 30);
    for limit in [None, ample] {
        assert!(!plan_selects_expand(low(), limit));
        assert!(plan_selects_expand(vec![("a", 200), ("b", 100_000)], limit));
        // An unknown NDV may be as large as the input.
        assert!(plan_selects_expand(vec![("a", 200)], limit));
    }
    assert!(plan_selects_expand(low(), Some(32 << 20)));
}

#[test]
fn distributed_multi_distinct_expands_when_the_copies_pay_off() {
    let plan_selects_expand =
        |rows: u64, ndvs: Vec<(&'static str, u64)>, aggr_exprs: Vec<Expr>, limit| {
            let table_schema = fields(&["g", "a", "b"]);
            let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
                "t".to_string(),
                Arc::new(MockTable {
                    name: "t",
                    schema: table_schema.clone(),
                    rows,
                    bytes: rows * 24,
                    ndvs,
                    eq_rows: vec![],
                }) as Arc<dyn TableSource>,
            )]);
            let agg = L::Aggregate {
                input: Box::new(L::TableScan(TableScanSpec::new("t", table_schema))),
                group_exprs: vec![col("g")],
                schema: fields(&["g", "x", "y"][..=aggr_exprs.len()]),
                aggr_exprs,
                grouping_sets: vec![],
                default_groups: vec![],
            };
            let cfg = ExecutionConfig::default()
                .with_memory_limit_bytes(limit)
                .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
            let plan = PhysicalPlanner::new(&cfg, &catalog)
                .plan(&bind_test_plan(agg))
                .unwrap();
            let selected = cfg
                .fast_paths
                .selections()
                .count(FastPath::AggDistributedDistinct)
                > 0;
            assert_eq!(plan.display_tree().contains("Expand"), selected);
            selected
        };
    let distinct = || {
        vec![
            goose_ir::count_distinct(col("a")),
            goose_ir::count_distinct(col("b")),
        ]
    };
    let ndvs = |g, a, b| vec![("g", g), ("a", a), ("b", b)];
    let ample = Some(16 << 30);
    for limit in [None, ample] {
        // 80 pairs from 100,000 rows: one small shuffle beats three copies per row.
        assert!(!plan_selects_expand(
            100_000,
            ndvs(10, 5, 3),
            distinct(),
            limit
        ));
        // The same domains over a large input: deduplicating first saves the shuffle.
        assert!(plan_selects_expand(
            100_000_000,
            ndvs(10, 5, 3),
            distinct(),
            limit
        ));
        // Many distinct values, many pairs across groups, and an unknown NDV.
        assert!(plan_selects_expand(
            100_000,
            ndvs(10, 5, 90_000),
            distinct(),
            limit
        ));
        assert!(plan_selects_expand(
            100_000,
            ndvs(1_000, 100, 100),
            distinct(),
            limit
        ));
        assert!(plan_selects_expand(
            100_000,
            vec![("g", 10), ("a", 5)],
            distinct(),
            limit
        ));
    }
    assert!(plan_selects_expand(
        100_000,
        ndvs(10, 5, 3),
        distinct(),
        Some(4 << 20)
    ));

    // Expand would keep one sketch per DISTINCT value.
    let sketch = vec![
        goose_ir::count_distinct(col("a")),
        Expr::Aggregate {
            func: goose_ir::AggFunc::ApproxCountDistinct,
            args: vec![col("b")],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        },
    ];
    assert!(!plan_selects_expand(
        100_000,
        ndvs(10, 90_000, 3),
        sketch,
        None
    ));
}

#[test]
fn small_preserved_semi_join_builds_the_preserved_rows() {
    use goose_distributed::WorkerNode;
    use goose_io::MemoryTableSource;
    use goose_ir::BinaryOp;
    use goose_vector::Vector;
    let l_schema = fields(&["lk", "lv"]);
    let r_schema = fields(&["rk", "rv"]);
    let batch = |schema: &Schema, columns: [Vec<i64>; 2]| {
        let columns = columns
            .into_iter()
            .map(|values| {
                let values: Vec<_> = values.into_iter().map(ScalarValue::Int64).collect();
                Vector::from_scalars(&DataType::Int64, &values).unwrap()
            })
            .collect();
        RowVector::new(Arc::new(schema.clone()), columns).unwrap()
    };
    // Each preserved key appears twice. Keys from 300 have no match, and every
    // matched key repeats on the right with values 0 through 6.
    let left = batch(
        &l_schema,
        [(0..1_000).map(|i| i / 2).collect(), (0..1_000).collect()],
    );
    let right = batch(
        &r_schema,
        [
            (0..20_000).map(|i| i % 300).collect(),
            (0..20_000).map(|i| i % 7).collect(),
        ],
    );
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "small_l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "small_l",
                l_schema.clone(),
                vec![left],
            )) as Arc<dyn TableSource>,
        ),
        (
            "big_r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "big_r",
                r_schema.clone(),
                vec![right],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let semi = |filter| L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "small_l",
            l_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new("big_r", r_schema.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: goose_ir::join_condition(vec![(col("lk"), col("rk"))], filter),
        schema: l_schema.clone(),
    };
    let expected = |rows: std::ops::Range<i64>| {
        rows.map(|i| vec![ScalarValue::Int64(i / 2), ScalarValue::Int64(i)])
            .collect::<Vec<_>>()
    };
    let sorted = |plan: &PhysicalPlan, cfg: &ExecutionConfig| {
        let (batches, _) = Coordinator::execute(plan, cfg, &catalog).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| b.active_indices().map(|i| b.get_row(i)).collect::<Vec<_>>())
            .collect();
        rows.sort_by_key(|row| match row[1] {
            ScalarValue::Int64(value) => value,
            _ => i64::MIN,
        });
        rows
    };
    let local = ExecutionConfig::default();
    let workers = (0..2)
        .map(|_| WorkerNode::start("127.0.0.1:0", local.clone()).unwrap())
        .collect::<Vec<_>>();
    let mut distributed = local
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
    // Without a broadcast, both inputs are hash partitioned on the join key.
    distributed.broadcast_threshold_bytes = 0;
    for cfg in [&local, &distributed] {
        let logical = bind_test_plan(semi(None));
        let plan = PhysicalPlanner::new(cfg, &catalog).plan(&logical).unwrap();
        let tree = plan.display_tree();
        assert!(tree.contains("HashJoinExec (RightSemi)"), "{tree}");
        assert_eq!(plan.schema(), logical.schema());
        assert_eq!(sorted(&plan, cfg), expected(0..600), "{tree}");

        // A residual keeps the original orientation.
        let filter = goose_ir::binary(col("lv"), BinaryOp::Lt, col("rv"));
        let plan = PhysicalPlanner::new(cfg, &catalog)
            .plan(&bind_test_plan(semi(Some(filter))))
            .unwrap();
        let tree = plan.display_tree();
        assert!(!tree.contains("RightSemi"), "{tree}");
        assert_eq!(sorted(&plan, cfg), expected(0..6), "{tree}");
    }
}

#[test]
fn local_inner_join_flips_wide_right_subtree_onto_narrow_left_build() {
    use goose_io::MemoryTableSource;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("ln", DataType::Utf8, false),
    ]);
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rp1", DataType::Decimal(19, 2), false),
        Field::new("rp2", DataType::Decimal(19, 2), false),
        Field::new("rp3", DataType::Utf8, false),
        Field::new("rp4", DataType::Utf8, false),
        Field::new("rp5", DataType::Date32, false),
    ]);
    let dim_schema = Schema::new(vec![Field::new("dk", DataType::Int64, false)]);

    let make_int_col = |n: usize| {
        Vector::from_scalars(
            &DataType::Int64,
            &(0..n as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let make_str_col = |n: usize| {
        Vector::from_scalars(
            &DataType::Utf8,
            &(0..n)
                .map(|i| ScalarValue::Utf8(format!("payload_value_{i:06}")))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let make_dec_col = |n: usize| {
        Vector::from_scalars(
            &DataType::Decimal(19, 2),
            &(0..n as i128)
                .map(|i| ScalarValue::Decimal128(i * 100, 19, 2))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let make_date_col = |n: usize| {
        Vector::from_scalars(
            &DataType::Date32,
            &(0..n as i32)
                .map(|i| ScalarValue::Date32(10_000 + i))
                .collect::<Vec<_>>(),
        )
        .unwrap()
    };

    let n_left = 1_000usize;
    let n_right = 1_200usize;
    let left_batch = RowVector::new(
        Arc::new(left_schema.clone()),
        vec![make_int_col(n_left), make_str_col(n_left)],
    )
    .unwrap();
    let right_batch = RowVector::new(
        Arc::new(right_schema.clone()),
        vec![
            make_int_col(n_right),
            make_dec_col(n_right),
            make_dec_col(n_right),
            make_str_col(n_right),
            make_str_col(n_right),
            make_date_col(n_right),
        ],
    )
    .unwrap();
    let dim_batch =
        RowVector::new(Arc::new(dim_schema.clone()), vec![make_int_col(n_left)]).unwrap();

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "narrow_t".into(),
        Arc::new(MemoryTableSource::new(
            "narrow_t",
            left_schema.clone(),
            vec![left_batch],
        )),
    );
    catalog.insert(
        "wide_t".into(),
        Arc::new(MemoryTableSource::new(
            "wide_t",
            right_schema.clone(),
            vec![right_batch],
        )),
    );
    catalog.insert(
        "dim_t".into(),
        Arc::new(MemoryTableSource::new(
            "dim_t",
            dim_schema.clone(),
            vec![dim_batch],
        )),
    );

    // Wrap left in a join subtree so scan_build_bytes does not apply; the general
    // inner-join byte-cost flip should still build the narrower left subtree.
    let left_sub = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "narrow_t",
            left_schema.clone(),
        ))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim_t",
            dim_schema.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("lk").eq(col("dk"))),
        schema: left_schema.merge(&dim_schema),
    };
    let left_proj = LogicalPlan::Project {
        input: Box::new(left_sub),
        exprs: vec![col("lk"), col("ln")],
        schema: left_schema.clone(),
    };
    let right_sub = LogicalPlan::TableScan(TableScanSpec::new("wide_t", right_schema.clone()));
    let top_schema = left_schema.merge(&right_schema);
    let logical = bind_test_plan(LogicalPlan::Join {
        left: Box::new(left_proj),
        right: Box::new(right_sub),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("lk").eq(col("rk"))),
        schema: top_schema.clone(),
    });

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    assert_eq!(plan.schema(), logical.schema());
    // Flipping wraps the swapped HashJoin in a Project restoring the original column order,
    // with wide_t on the probe (left) side and narrow_t on the build (right) side.
    let PhysicalPlan::Project { input, .. } = &plan else {
        panic!(
            "expected flipped Project over HashJoin, got:\n{}",
            plan.display_tree()
        );
    };
    let PhysicalPlan::HashJoin { left, right, .. } = input.as_ref() else {
        panic!("expected HashJoin, got:\n{}", plan.display_tree());
    };
    assert!(
        left.display_tree().contains("wide_t") && right.display_tree().contains("narrow_t"),
        "expected wide_t on probe and narrow_t on build:\n{}",
        plan.display_tree()
    );
}

fn memory_table(
    name: &str,
    schema: &Schema,
    columns: Vec<Vec<ScalarValue>>,
) -> Arc<dyn TableSource> {
    let columns = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(f, values)| goose_vector::Vector::from_scalars(&f.data_type, &values).unwrap())
        .collect();
    let batch = RowVector::new(Arc::new(schema.clone()), columns).unwrap();
    Arc::new(goose_io::MemoryTableSource::new(
        name,
        schema.clone(),
        vec![batch],
    ))
}

fn sorted_rows(
    plan: &PhysicalPlan,
    cfg: &ExecutionConfig,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
) -> Vec<Vec<ScalarValue>> {
    let (batches, _) = Coordinator::execute(plan, cfg, catalog).unwrap();
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|b| b.active_indices().map(|i| b.get_row(i)).collect::<Vec<_>>())
        .collect();
    rows.sort_by_key(|row| format!("{row:?}"));
    rows
}

fn logical_join(
    left: L,
    right: L,
    join_type: JoinType,
    on: Vec<(Expr, Expr)>,
    filter: Option<Expr>,
) -> L {
    let schema = Schema::new(join_type.output_columns(
        left.schema().fields,
        right.schema().fields,
        |f| *f = f.clone().with_nullable(true),
    ));
    L::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(join_type),
        condition: goose_ir::join_condition(on, filter),
        schema,
    }
}

fn find_hash_join(plan: &PhysicalPlan) -> &PhysicalPlan {
    let mut found = None;
    plan.visit(&mut |p| {
        if found.is_none() && matches!(p, PhysicalPlan::HashJoin { .. }) {
            found = Some(p);
        }
    });
    found.expect("hash join")
}

#[test]
fn int64_float_join_repartitions_on_double_casts_without_false_matches() {
    use goose_distributed::WorkerNode;
    const TWO_53: i64 = 1 << 53;
    let l_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, true),
        Field::new("lv", DataType::Int64, false),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Float64, true),
        Field::new("rv", DataType::Int64, false),
    ]);
    let ints = |values: &[i64]| values.iter().map(|&v| ScalarValue::Int64(v)).collect();
    let mut lk: Vec<_> = ints(&[TWO_53, TWO_53 + 1, 3, 0, -(TWO_53 + 1), i64::MAX]);
    lk.push(ScalarValue::Null(DataType::Int64));
    let mut rk: Vec<_> = [
        TWO_53 as f64,
        3.0,
        -0.0,
        -(TWO_53 as f64),
        f64::NAN,
        i64::MAX as f64,
    ]
    .into_iter()
    .map(ScalarValue::Float64)
    .collect();
    rk.push(ScalarValue::Null(DataType::Float64));
    let catalog = HashMap::from([
        (
            "l".to_owned(),
            memory_table("l", &l_schema, vec![lk, ints(&[0, 1, 2, 3, 4, 5, 6])]),
        ),
        (
            "r".to_owned(),
            memory_table(
                "r",
                &r_schema,
                vec![rk, ints(&[10, 11, 12, 13, 14, 15, 16])],
            ),
        ),
    ]);
    let local = ExecutionConfig::default();
    let workers = (0..2)
        .map(|_| WorkerNode::start("127.0.0.1:0", local.clone()).unwrap())
        .collect::<Vec<_>>();
    let mut distributed = local
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
    // Treat both inputs as too large to replicate.
    distributed.broadcast_threshold_bytes = 0;
    let scan = |name: &str, schema: &Schema| L::TableScan(TableScanSpec::new(name, schema.clone()));
    for join_type in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        for flipped in [false, true] {
            let (left, right, on) = if flipped {
                (
                    scan("r", &r_schema),
                    scan("l", &l_schema),
                    (col("rk"), col("lk")),
                )
            } else {
                (
                    scan("l", &l_schema),
                    scan("r", &r_schema),
                    (col("lk"), col("rk")),
                )
            };
            let logical = bind_test_plan(logical_join(left, right, join_type, vec![on], None));
            let local_plan = PhysicalPlanner::new(&local, &catalog)
                .plan(&logical)
                .unwrap();
            let PhysicalPlan::HashJoin { on, .. } = find_hash_join(&local_plan) else {
                unreachable!()
            };
            assert!(
                on.iter().all(
                    |(l, r)| !matches!(l, Expr::Cast { .. }) && !matches!(r, Expr::Cast { .. })
                ),
                "{}",
                local_plan.display_tree()
            );
            let plan = PhysicalPlanner::new(&distributed, &catalog)
                .plan(&logical)
                .unwrap();
            let tree = plan.display_tree();
            assert_eq!(
                tree.matches("ShuffleExchangeExec: Hash").count(),
                2,
                "{tree}"
            );
            assert!(
                !tree.contains("Broadcast") && !tree.contains("ShuffleExchangeExec: Single"),
                "{tree}"
            );
            let PhysicalPlan::HashJoin { on, filter, .. } = find_hash_join(&plan) else {
                unreachable!()
            };
            assert!(
                on.iter().all(|(l, r)| [l, r].into_iter().all(|e| matches!(
                    e,
                    Expr::Cast {
                        data_type: DataType::Float64,
                        ..
                    }
                ))),
                "{tree}"
            );
            // The uncast keys still decide each match exactly.
            let exact = filter.as_ref().expect("exact key residual").to_string();
            assert!(exact.contains("lk") && exact.contains("rk"), "{tree}");
            let rows = sorted_rows(&plan, &distributed, &catalog);
            assert_eq!(rows, sorted_rows(&local_plan, &local, &catalog), "{tree}");
            if join_type == JoinType::Inner && !flipped {
                // 2^53 + 1 and -(2^53 + 1) round onto 2^53 and -2^53 but never equal them.
                let pair = |k: i64, v: i64, x: f64, w: i64| {
                    vec![
                        ScalarValue::Int64(k),
                        ScalarValue::Int64(v),
                        ScalarValue::Float64(x),
                        ScalarValue::Int64(w),
                    ]
                };
                let mut expected = vec![
                    pair(TWO_53, 0, TWO_53 as f64, 10),
                    pair(3, 2, 3.0, 11),
                    pair(0, 3, -0.0, 12),
                ];
                expected.sort_by_key(|row| format!("{row:?}"));
                assert_eq!(rows, expected, "{tree}");
            }
        }
    }

    // Colliding unqualified column names without ColumnIds must never resolve both sides
    // of the residual filter to slot 0 (`left.k = left.k`), while distinct ColumnIds
    // disambiguate same-named columns and still hash-repartition cleanly.
    let raw_l_schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let raw_r_schema = Schema::new(vec![Field::new("k", DataType::Float64, true)]);
    let id_l_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true).with_id(goose_ir::next_column_id()),
    ]);
    let id_r_schema = Schema::new(vec![
        Field::new("k", DataType::Float64, true).with_id(goose_ir::next_column_id()),
    ]);
    let l_vals = ints(&[TWO_53, TWO_53 + 1, i64::MAX]);
    let r_vals: Vec<_> = [TWO_53 as f64, i64::MAX as f64]
        .into_iter()
        .map(ScalarValue::Float64)
        .collect();
    let same_name_catalog = HashMap::from([
        (
            "raw_l".to_owned(),
            memory_table("raw_l", &raw_l_schema, vec![l_vals.clone()]),
        ),
        (
            "raw_r".to_owned(),
            memory_table("raw_r", &raw_r_schema, vec![r_vals.clone()]),
        ),
        (
            "id_l".to_owned(),
            memory_table("id_l", &id_l_schema, vec![l_vals]),
        ),
        (
            "id_r".to_owned(),
            memory_table("id_r", &id_r_schema, vec![r_vals]),
        ),
    ]);
    let raw_l = bind_test_plan(scan("raw_l", &raw_l_schema));
    let raw_r = bind_test_plan(scan("raw_r", &raw_r_schema));
    let raw_join = bind_test_plan(logical_join(
        raw_l.clone(),
        raw_r.clone(),
        JoinType::Inner,
        vec![(
            col_ref(raw_l.schema_ref().field(0)),
            col_ref(raw_r.schema_ref().field(0)),
        )],
        None,
    ));
    let raw_local = PhysicalPlanner::new(&local, &same_name_catalog)
        .plan(&raw_join)
        .unwrap();
    let raw_dist = PhysicalPlanner::new(&distributed, &same_name_catalog)
        .plan(&raw_join)
        .unwrap();
    assert_eq!(
        sorted_rows(&raw_dist, &distributed, &same_name_catalog),
        vec![vec![
            ScalarValue::Int64(TWO_53),
            ScalarValue::Float64(TWO_53 as f64),
        ]],
    );
    assert_eq!(
        sorted_rows(&raw_dist, &distributed, &same_name_catalog),
        sorted_rows(&raw_local, &local, &same_name_catalog),
    );

    let id_join = bind_test_plan(logical_join(
        scan("id_l", &id_l_schema),
        scan("id_r", &id_r_schema),
        JoinType::Inner,
        vec![(col_ref(id_l_schema.field(0)), col_ref(id_r_schema.field(0)))],
        None,
    ));
    let id_dist = PhysicalPlanner::new(&distributed, &same_name_catalog)
        .plan(&id_join)
        .unwrap();
    assert_eq!(
        id_dist
            .display_tree()
            .matches("ShuffleExchangeExec: Hash")
            .count(),
        2,
        "{}",
        id_dist.display_tree()
    );
    assert_eq!(
        sorted_rows(&id_dist, &distributed, &same_name_catalog),
        vec![vec![
            ScalarValue::Int64(TWO_53),
            ScalarValue::Float64(TWO_53 as f64),
        ]],
    );
}

#[test]
fn non_equi_joins_broadcast_the_smaller_input() {
    use goose_distributed::WorkerNode;
    let s_schema = fields(&["a"]);
    let b_schema = fields(&["b"]);
    let ints = |n: i64| (0..n).map(ScalarValue::Int64).collect();
    let catalog = HashMap::from([
        (
            "small".to_owned(),
            memory_table("small", &s_schema, vec![ints(8)]),
        ),
        (
            "large".to_owned(),
            memory_table("large", &b_schema, vec![ints(400)]),
        ),
    ]);
    let local = ExecutionConfig::default();
    let workers = (0..2)
        .map(|_| WorkerNode::start("127.0.0.1:0", local.clone()).unwrap())
        .collect::<Vec<_>>();
    let mut distributed = local
        .clone()
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
        });
    // Neither input is admissible for a cost-based broadcast.
    distributed.broadcast_threshold_bytes = 0;
    let small = L::TableScan(TableScanSpec::new("small", s_schema));
    let large = L::TableScan(TableScanSpec::new("large", b_schema));
    let lt = || Some(goose_ir::binary(col("a"), goose_ir::BinaryOp::Lt, col("b")));
    let gt = || Some(goose_ir::binary(col("b"), goose_ir::BinaryOp::Gt, col("a")));
    for (join_type, left, right, filter, replicated) in [
        (JoinType::Inner, &small, &large, lt(), Some("small")),
        (JoinType::Inner, &large, &small, gt(), Some("small")),
        (JoinType::Right, &small, &large, lt(), Some("small")),
        (JoinType::Right, &large, &small, gt(), Some("large")),
        (JoinType::Full, &small, &large, lt(), None),
    ] {
        let logical = bind_test_plan(logical_join(
            left.clone(),
            right.clone(),
            join_type,
            vec![],
            filter,
        ));
        let plan = PhysicalPlanner::new(&distributed, &catalog)
            .plan(&logical)
            .unwrap();
        let tree = plan.display_tree();
        assert_eq!(plan.schema(), logical.schema());
        let PhysicalPlan::HashJoin { right: build, .. } = find_hash_join(&plan) else {
            unreachable!()
        };
        match replicated {
            Some(table) => {
                assert!(
                    matches!(build.as_ref(), PhysicalPlan::Exchange { partitioning: Partitioning::Broadcast, input, .. }
                        if matches!(input.as_ref(), PhysicalPlan::Scan { spec } if spec.table_name == table)),
                    "{join_type:?} should replicate {table}:\n{tree}"
                );
                assert!(!tree.contains("ShuffleExchangeExec: Single"), "{tree}");
            }
            None => assert_eq!(
                tree.matches("ShuffleExchangeExec: Single").count(),
                2,
                "{tree}"
            ),
        }
        let local_plan = PhysicalPlanner::new(&local, &catalog)
            .plan(&logical)
            .unwrap();
        assert_eq!(
            sorted_rows(&plan, &distributed, &catalog),
            sorted_rows(&local_plan, &local, &catalog),
            "{tree}"
        );
    }
}

#[test]
fn partitioned_sink_hashes_rows_by_partition_columns() {
    use goose_ir::SinkWriteMode;
    let schema = fields(&["p", "v"]).with_global_ids();
    let catalog = HashMap::from([(
        "t".to_owned(),
        Arc::new(Stats(schema.clone())) as Arc<dyn TableSource>,
    )]);
    let cfg = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let scan = L::TableScan(TableScanSpec::new("t", schema.clone()));
    let sink = |input: &L, target: &str, format: SinkFormat, partition_by: &[&str]| {
        let mut spec = SinkSpec::new(target, format, SinkWriteMode::Overwrite);
        spec.partition_by = partition_by.iter().map(|c| c.to_string()).collect();
        let plan = PhysicalPlanner::new(&cfg, &catalog)
            .plan_sink(input, &spec)
            .unwrap();
        let PhysicalPlan::Sink { input, .. } = plan else {
            panic!("expected sink root")
        };
        *input
    };
    let hash_slots = |plan: &PhysicalPlan| match plan {
        PhysicalPlan::Exchange {
            partitioning: Partitioning::Hash(keys, 4),
            input,
            ..
        } => Some(
            keys.iter()
                .map(|k| goose_ir::properties::column_slot(k, &input.schema()))
                .collect::<Vec<_>>(),
        ),
        _ => None,
    };
    for format in [SinkFormat::Parquet, SinkFormat::Iceberg, SinkFormat::Goose] {
        let input = sink(&scan, "out/", format.clone(), &["p"]);
        assert_eq!(
            hash_slots(&input),
            Some(vec![Some(0)]),
            "{}",
            input.display_tree()
        );
        let input = sink(&scan, "out/", format, &["v", "p"]);
        assert_eq!(
            hash_slots(&input),
            Some(vec![Some(1), Some(0)]),
            "{}",
            input.display_tree()
        );
    }
    // Unpartitioned, unresolved and memory sinks keep the input layout.
    for (target, format, partition_by) in [
        ("out/", SinkFormat::Parquet, &[][..]),
        ("out/", SinkFormat::Parquet, &["missing"][..]),
        ("out/", SinkFormat::Memory, &["p"][..]),
    ] {
        let input = sink(&scan, target, format, partition_by);
        assert!(
            matches!(input, PhysicalPlan::Scan { .. }),
            "{}",
            input.display_tree()
        );
    }
    // A grouping on the partition column already gives each value a single writer.
    let grouped = L::Aggregate {
        input: Box::new(scan),
        group_exprs: vec![col_ref(schema.field(0))],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![schema.field(0).clone()]),
    };
    let input = sink(&grouped, "out/", SinkFormat::Parquet, &["p"]);
    let tree = input.display_tree();
    assert!(hash_slots(&input).is_none(), "{tree}");
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash").count(),
        1,
        "{tree}"
    );
}

#[test]
fn filtered_distinct_aggregates_plan_in_distributed_phases() {
    let schema = Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("x", DataType::Int64, true),
        Field::new("y", DataType::Int64, true),
    ]);
    let column = |values: Vec<Option<i64>>| {
        values
            .into_iter()
            .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect()
    };
    let n = 600;
    let catalog = HashMap::from([(
        "t".to_owned(),
        memory_table(
            "t",
            &schema,
            vec![
                column((0..n).map(|i| (i % 7 != 0).then_some(i % 5)).collect()),
                column((0..n).map(|i| (i % 11 != 0).then_some(i % 37)).collect()),
                column((0..n).map(|i| (i % 13 != 0).then_some(i % 9 - 4)).collect()),
            ],
        ),
    )]);
    let positive = || {
        Some(Box::new(goose_ir::binary(
            col("y"),
            goose_ir::BinaryOp::Gt,
            lit(0i64),
        )))
    };
    let aggregate = |func, filter: Option<Box<Expr>>| Expr::Aggregate {
        func,
        args: vec![col("x")],
        distinct: true,
        filter,
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    };
    let aggr_exprs = vec![
        aggregate(goose_ir::AggFunc::Count, positive()),
        aggregate(goose_ir::AggFunc::Max, positive()),
        aggregate(goose_ir::AggFunc::Count, None),
        aggregate(
            goose_ir::AggFunc::Count,
            Some(Box::new(goose_ir::binary(
                col("y"),
                goose_ir::BinaryOp::Lt,
                lit(0i64),
            ))),
        ),
    ];
    let local = ExecutionConfig::default();
    let distributed = local
        .clone()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    for group_exprs in [vec![], vec![col("g")]] {
        let out = Schema::new(
            group_exprs
                .iter()
                .map(|_| Field::new("g", DataType::Int64, true))
                .chain(
                    (0..aggr_exprs.len())
                        .map(|i| Field::new(format!("a{i}"), DataType::Int64, i % 2 == 1)),
                )
                .collect(),
        );
        let logical = bind_test_plan(L::Aggregate {
            input: Box::new(L::TableScan(TableScanSpec::new("t", schema.clone()))),
            group_exprs,
            aggr_exprs: aggr_exprs.clone(),
            grouping_sets: vec![],
            default_groups: vec![],
            schema: out,
        });
        let plan = PhysicalPlanner::new(&distributed, &catalog)
            .plan(&logical)
            .unwrap();
        let tree = plan.display_tree();
        assert!(
            !tree.contains("HashAggExec (Single)")
                && tree.contains("ExpandExec")
                && tree.contains("HashAggExec (Partial)")
                && tree.contains("HashAggExec (Final)"),
            "{tree}"
        );
        let local_plan = PhysicalPlanner::new(&local, &catalog)
            .plan(&logical)
            .unwrap();
        assert_eq!(
            sorted_rows(&plan, &distributed, &catalog),
            sorted_rows(&local_plan, &local, &catalog),
            "{tree}"
        );
    }
}

#[test]
fn partial_before_join_counts_unmatched_input_keys() {
    let fact = fields(&["k", "value"]).with_global_ids();
    let dim = fields(&["id", "label"]).with_global_ids();
    let input = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact.clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("dim", dim.clone()),
        }),
        schema: fact.merge(&dim),
        build_side: BuildSide::Right,
        join_type: JoinType::Inner,
        on: vec![(col_ref(fact.field(0)), col_ref(dim.field(0)))],
        filter: None,
        null_equals_null: vec![],
        output_projection: None,
    };
    for (ndv, expect_partial) in [(100_000, false), (100, true)] {
        let table = |name, schema, rows, key, n| {
            Arc::new(MockTable {
                name,
                schema,
                rows,
                bytes: rows * 16,
                ndvs: vec![(key, n)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>
        };
        let catalog = HashMap::from([
            (
                "fact".into(),
                table("fact", fact.clone(), 100_000, "k", ndv),
            ),
            ("dim".into(), table("dim", dim.clone(), 100, "id", 100)),
        ]);
        for workers in [1, 4] {
            let plan = eager::plan(
                &input,
                &[col_ref(dim.field(1))],
                &[goose_ir::sum(col_ref(fact.field(1)))],
                &input.schema(),
                workers,
                &catalog,
                None,
            )
            .unwrap();
            assert_eq!(plan.is_some(), expect_partial);
        }
    }
}

#[test]
fn logical_reduction_weights_match_the_physical_cost_profile() {
    assert_eq!(
        eager::reduction_weights(CostProfile::default()),
        goose_ir::stats::reduction::ReductionWeights::default()
    );
}

#[test]
fn filtered_fact_unique_key_declines_eager_agg() {
    // 1M-row fact table with unique-cardinality key (`ndv = 1_000_000`, stats only,
    // no unique constraint) filtered on another column down to 100K rows, joined to a
    // 100K-row dimension with a Utf8 label. Ordinary GROUP BY COUNT(*) on the filtered
    // fact spine must not double-attenuate the filter.
    let bind = |f: Field| f.with_id(goose_ir::next_column_id());
    let k_field = bind(Field::new("k", DataType::Int32, false));
    let k2_field = bind(Field::new("k2", DataType::Int32, false));
    let flag_field = bind(Field::new("flag", DataType::Int32, false));
    let fact_schema = Schema::new(vec![k_field, k2_field, flag_field]);
    let label_field = bind(Field::new("label", DataType::Utf8, true));
    let dim_schema = Schema::new(vec![
        bind(Field::new("id", DataType::Int32, false)),
        label_field.clone(),
    ]);

    let mut fact_spec = TableScanSpec::new("fact", fact_schema.clone());
    fact_spec.filters.push(col("flag").eq(lit(1i32)));
    let joined = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan { spec: fact_spec }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("dim", dim_schema.clone()),
        }),
        schema: fact_schema.merge(&dim_schema),
        build_side: BuildSide::Right,
        join_type: JoinType::Inner,
        on: vec![(col("k"), col("id"))],
        filter: None,
        null_equals_null: vec![],
        output_projection: None,
    };
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "fact".into(),
            Arc::new(MockTable {
                name: "fact",
                schema: fact_schema,
                rows: 1_000_000,
                bytes: 1_000_000 * 12,
                ndvs: vec![("k", 1_000_000), ("k2", 10)],
                eq_rows: vec![("flag", 100_000.0)],
            }) as Arc<dyn TableSource>,
        ),
        (
            "dim".into(),
            Arc::new(MockTable {
                name: "dim",
                schema: dim_schema,
                rows: 100_000,
                bytes: 100_000 * 36,
                ndvs: vec![("id", 100_000)],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
    ]);

    let agg_schema = Schema::new(vec![
        label_field,
        bind(Field::new("cnt", DataType::Int64, false)),
    ]);
    for workers in [1, 4] {
        assert!(
            eager::plan(
                &joined,
                &[col("label")],
                &[goose_ir::count(col("k"))],
                &agg_schema,
                workers,
                &catalog,
                None,
            )
            .unwrap()
            .is_none(),
            "filtered unique fact key must not split GROUP BY COUNT for workers={workers}"
        );
    }
}

#[test]
fn local_partial_declines_large_group_table_before_tiny_dict_dimension() {
    let fact_schema = Schema::new(vec![
        Field::new("ss_store_sk", DataType::Int32, false),
        Field::new("i_category", DataType::Utf8, true),
        Field::new("i_brand", DataType::Utf8, true),
        Field::new("d_year", DataType::Int32, false),
        Field::new("d_moy", DataType::Int32, false),
        Field::new("ss_sales_price", DataType::Decimal(18, 2), true),
    ])
    .with_global_ids();
    let store_schema = Schema::new(vec![
        Field::new("s_store_sk", DataType::Int32, false),
        Field::new("s_store_name", DataType::Utf8, true),
        Field::new("s_company_name", DataType::Utf8, true),
    ])
    .with_global_ids();
    let input = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact_schema.clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("store", store_schema.clone()),
        }),
        schema: fact_schema.merge(&store_schema),
        build_side: BuildSide::Right,
        join_type: JoinType::Inner,
        on: vec![(
            col_ref(fact_schema.field(0)),
            col_ref(store_schema.field(0)),
        )],
        filter: None,
        null_equals_null: vec![],
        output_projection: None,
    };
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "fact".into(),
            Arc::new(MockTable {
                name: "fact",
                schema: fact_schema.clone(),
                rows: 675_000_000,
                bytes: 675_000_000 * 64,
                ndvs: vec![
                    ("ss_store_sk", 1_002),
                    ("i_category", 10),
                    ("i_brand", 712),
                    ("d_year", 3),
                    ("d_moy", 12),
                ],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
        (
            "store".into(),
            Arc::new(MockTable {
                name: "store",
                schema: store_schema.clone(),
                rows: 1_002,
                bytes: 1_002 * 68,
                ndvs: vec![
                    ("s_store_sk", 1_002),
                    ("s_store_name", 25),
                    ("s_company_name", 1),
                ],
                eq_rows: vec![],
            }) as Arc<dyn TableSource>,
        ),
    ]);
    let sum_price = goose_ir::sum(col_ref(fact_schema.field(5)));

    // High-cardinality DS47 shape: local mode declines pushing Partial below 1,002-row store.
    let wide_groups = vec![
        col_ref(fact_schema.field(1)),
        col_ref(fact_schema.field(2)),
        col_ref(store_schema.field(1)),
        col_ref(store_schema.field(2)),
        col_ref(fact_schema.field(3)),
        col_ref(fact_schema.field(4)),
    ];
    let wide_out = Schema::new(vec![
        fact_schema.field(1).clone(),
        fact_schema.field(2).clone(),
        store_schema.field(1).clone(),
        store_schema.field(2).clone(),
        fact_schema.field(3).clone(),
        fact_schema.field(4).clone(),
        Field::new("sum_sales", DataType::Decimal(38, 2), true).with_id(goose_ir::next_column_id()),
    ]);
    assert!(
        eager::plan(
            &input,
            &wide_groups,
            std::slice::from_ref(&sum_price),
            &wide_out,
            1,
            &catalog,
            None,
        )
        .unwrap()
        .is_none(),
        "local mode must not split Partial+Final with millions of groups before 1,002-row store"
    );

    // Distributed mode still pushes Partial before the exchange.
    assert!(
        eager::plan(
            &input,
            &wide_groups,
            std::slice::from_ref(&sum_price),
            &wide_out,
            4,
            &catalog,
            None,
        )
        .unwrap()
        .is_some()
    );

    // Low-cardinality grouping (`1002 * 3 = 3,006 <= 262,144`) still pushes Partial locally.
    let small_groups = vec![
        col_ref(store_schema.field(1)),
        col_ref(fact_schema.field(3)),
    ];
    let small_out = Schema::new(vec![
        store_schema.field(1).clone(),
        fact_schema.field(3).clone(),
        Field::new("sum_sales", DataType::Decimal(38, 2), true).with_id(goose_ir::next_column_id()),
    ]);
    assert!(
        eager::plan(
            &input,
            &small_groups,
            std::slice::from_ref(&sum_price),
            &small_out,
            1,
            &catalog,
            None,
        )
        .unwrap()
        .is_some()
    );
}

#[test]
fn distributed_hash_repartition_flips_smaller_left_onto_build_with_parity() {
    let small_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ])
    .with_global_ids();
    let large_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Utf8, true),
    ])
    .with_global_ids();

    let small_rows = 32usize;
    let large_rows = 512usize;
    let small_ks: Vec<_> = (0..small_rows)
        .map(|i| {
            if i % 11 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 24) as i64)
            }
        })
        .collect();
    let small_vs: Vec<_> = (0..small_rows)
        .map(|i| ScalarValue::Int64(i as i64 * 10))
        .collect();
    let large_ks: Vec<_> = (0..large_rows)
        .map(|i| {
            if i % 19 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((i % 20) as i64)
            }
        })
        .collect();
    let large_vs: Vec<_> = (0..large_rows)
        .map(|i| ScalarValue::Utf8(format!("payload-{i:04}-{}", "x".repeat(48))))
        .collect();

    let mut catalog = HashMap::new();
    catalog.insert(
        "small".to_owned(),
        memory_table("small", &small_schema, vec![small_ks, small_vs]),
    );
    catalog.insert(
        "large".to_owned(),
        memory_table("large", &large_schema, vec![large_ks, large_vs]),
    );

    let small_scan = L::TableScan(TableScanSpec::new("small", small_schema.clone()));
    let large_scan = L::TableScan(TableScanSpec::new("large", large_schema.clone()));

    let cfg_local = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::Local);
    let mut cfg_dist = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    // Force hash repartition so the build-side flip runs on co-partitioned hash exchanges.
    cfg_dist.broadcast_threshold_bytes = 0;

    let contains_scan = |plan: &PhysicalPlan, target: &str| {
        let mut found = false;
        plan.visit(&mut |p| {
            if let PhysicalPlan::Scan { spec } = p
                && spec.table_name == target
            {
                found = true;
            }
        });
        found
    };
    let contains_broadcast = |plan: &PhysicalPlan| {
        let mut found = false;
        plan.visit(&mut |p| {
            if matches!(
                p,
                PhysicalPlan::Exchange {
                    partitioning: Partitioning::Broadcast,
                    ..
                }
            ) {
                found = true;
            }
        });
        found
    };

    for (logical_kind, expected_dist_kind) in [
        (JoinType::Inner, JoinType::Inner),
        (JoinType::Left, JoinType::Right),
    ] {
        let join = logical_join(
            small_scan.clone(),
            large_scan.clone(),
            logical_kind,
            vec![(
                col_ref(small_schema.field(0)),
                col_ref(large_schema.field(0)),
            )],
            None,
        );
        let join = bind_test_plan(join);
        let plan_1w = PhysicalPlanner::new(&cfg_local, &catalog)
            .plan_for_workers(&join, 1)
            .unwrap();
        let plan_4w = PhysicalPlanner::new(&cfg_dist, &catalog)
            .plan_for_workers(&join, 4)
            .unwrap();

        assert!(
            !contains_broadcast(&plan_4w),
            "{logical_kind:?}: expected co-partitioned hash exchange, not broadcast:\n{}",
            plan_4w.display_tree()
        );
        crate::distributed::verify_plan_layouts(&plan_4w, 4, &catalog)
            .expect("flipped distributed hash join must satisfy strict layouts");

        let PhysicalPlan::HashJoin {
            left,
            right,
            join_type,
            ..
        } = find_hash_join(&plan_4w)
        else {
            unreachable!()
        };
        assert_eq!(*join_type, expected_dist_kind);
        assert!(
            contains_scan(right, "small") && contains_scan(left, "large"),
            "{logical_kind:?}: expected smaller `small` on build (right) and `large` on probe (left):\n{}",
            plan_4w.display_tree()
        );

        let expected_rows = sorted_rows(&plan_1w, &cfg_local, &catalog);
        let actual_rows = sorted_rows(&plan_4w, &cfg_dist, &catalog);
        assert!(!expected_rows.is_empty());
        assert_eq!(plan_4w.schema(), plan_1w.schema());
        assert_eq!(actual_rows, expected_rows);
    }

    // Sanity check: when left is already larger than right, do not flip.
    let natural = logical_join(
        large_scan,
        small_scan,
        JoinType::Inner,
        vec![(
            col_ref(large_schema.field(0)),
            col_ref(small_schema.field(0)),
        )],
        None,
    );
    let natural = bind_test_plan(natural);
    let plan_nat = PhysicalPlanner::new(&cfg_dist, &catalog)
        .plan_for_workers(&natural, 4)
        .unwrap();
    let PhysicalPlan::HashJoin { left, right, .. } = find_hash_join(&plan_nat) else {
        unreachable!()
    };
    assert!(contains_scan(left, "large") && contains_scan(right, "small"));
}

#[test]
fn shared_cte_cost_weighted_prepartition_and_shared_broadcast_with_parity() {
    use goose_ir::BinaryOp;
    use goose_ir::CteDef;
    use goose_ir::binary;
    use goose_vector::MemoryTableSource;
    use goose_vector::Vector;

    use crate::distributed::Coordinator;
    use crate::distributed::verify_plan_layouts;

    let sorted_rows = |batches: &[RowVector]| -> Vec<Vec<String>> {
        let mut out = Vec::new();
        for batch in batches {
            let compact = batch.compact();
            for row in 0..compact.num_rows {
                out.push(
                    compact
                        .columns
                        .iter()
                        .map(|c| format!("{:?}", c.get_scalar(row)))
                        .collect(),
                );
            }
        }
        out.sort();
        out
    };

    let make_source =
        |name: &str, prefix: &str, n: usize, shift: i64| -> (Schema, Arc<dyn TableSource>) {
            let schema = Schema::new(vec![
                Field::new(format!("{prefix}_k1"), DataType::Int64, true),
                Field::new(format!("{prefix}_k2"), DataType::Int64, true),
                Field::new(format!("{prefix}_k3"), DataType::Int64, true),
                Field::new(format!("{prefix}_flag"), DataType::Int64, false),
                Field::new(format!("{prefix}_bool"), DataType::Boolean, false),
                Field::new(format!("{prefix}_v"), DataType::Int64, false),
            ]);
            let mut batches = Vec::new();
            let chunk = 64usize;
            let mut off = 0usize;
            while off < n {
                let len = (n - off).min(chunk);
                let k1: Vec<ScalarValue> = (off..off + len)
                    .map(|i| {
                        if i % 17 == 0 {
                            ScalarValue::Null(DataType::Int64)
                        } else {
                            ScalarValue::Int64(((i as i64) + shift) % 128)
                        }
                    })
                    .collect();
                let k2: Vec<ScalarValue> = (off..off + len)
                    .map(|i| {
                        if i % 23 == 0 {
                            ScalarValue::Null(DataType::Int64)
                        } else {
                            ScalarValue::Int64(((i as i64) * 3 + shift) % 13)
                        }
                    })
                    .collect();
                let k3: Vec<ScalarValue> = (off..off + len)
                    .map(|i| ScalarValue::Int64(((i as i64) * 5 + shift) % 11))
                    .collect();
                let flag: Vec<ScalarValue> = (off..off + len)
                    .map(|i| ScalarValue::Int64((i % 20) as i64))
                    .collect();
                let bflag: Vec<ScalarValue> = (off..off + len)
                    .map(|i| ScalarValue::Boolean(i % 2 == 0))
                    .collect();
                let v: Vec<ScalarValue> = (off..off + len)
                    .map(|i| ScalarValue::Int64((i as i64) * 7 + shift))
                    .collect();
                let batch = RowVector::new(
                    Arc::new(schema.clone()),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &k1).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &k2).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &k3).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &flag).unwrap(),
                        Vector::from_scalars(&DataType::Boolean, &bflag).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &v).unwrap(),
                    ],
                )
                .unwrap();
                batches.push(batch);
                off += len;
            }
            (
                schema.clone(),
                Arc::new(MemoryTableSource::new(name, schema, batches)),
            )
        };

    let (base_schema, base_src) = make_source("base_fact", "b", 512, 0);
    let (big_schema, big_src) = make_source("big_probe", "p", 4_096, 1);
    let (small_schema, small_src) = make_source("small_dim", "d", 32, 2);

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert("base_fact".into(), base_src);
    catalog.insert("big_probe".into(), big_src);
    catalog.insert("small_dim".into(), small_src);

    let cfg_1w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::Local);
    let mut cfg_4w_no_bcast = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w_no_bcast.broadcast_threshold_bytes = 0;

    let alias_ref = |id: u64, schema: &Schema, alias: &str| -> L {
        L::CteRef {
            id,
            schema: schema.with_qualifier(alias),
        }
    };

    // 1. Explicit Hash pre-partitioning on a Scan CTE referenced by a self-join (`a.k1 = b.k1`):
    //    without pre-partitioning, both sides of the self-join would insert Hash exchanges (2);
    //    with pre-partitioning, the CTE hashes ONCE into the shared stage and the self-join
    //    consumes `CteRef(Hash([k1], 4))` with zero consumer exchanges (total Hash exchanges = 1).
    let self_join_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 1,
            plan: L::TableScan(TableScanSpec::new("base_fact", base_schema.clone())),
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(alias_ref(1, &base_schema, "a")),
            right: Box::new(alias_ref(1, &base_schema, "b")),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(
                goose_ir::qualified_col("a", "b_k1").eq(goose_ir::qualified_col("b", "b_k1")),
            ),
            schema: base_schema
                .with_qualifier("a")
                .merge(&base_schema.with_qualifier("b")),
        }),
    };
    let self_join_logical = bind_test_plan(self_join_logical);
    let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan(&self_join_logical)
        .unwrap();
    let plan_4w = PhysicalPlanner::new(&cfg_4w_no_bcast, &catalog)
        .plan(&self_join_logical)
        .unwrap();
    let tree = plan_4w.display_tree();
    assert_eq!(
        tree.matches("ShuffleExchangeExec: Hash").count(),
        1,
        "shared Scan CTE self-join must pre-partition once (1 Hash exchange total):\n{tree}"
    );
    verify_plan_layouts(&plan_4w, 4, &catalog).unwrap();
    let (rows_1w, _) = Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap();
    let (rows_4w, _) = Coordinator::execute(&plan_4w, &cfg_4w_no_bcast, &catalog).unwrap();
    assert_eq!(sorted_rows(&rows_4w), sorted_rows(&rows_1w));

    // 2. Cross-consumer subset pre-partitioning: Consumer 1 joins on `(b_k1, b_k2)` and Consumer 2
    //    aggregates on `(b_k1, b_k3)`. Pre-partitioning the CTE on the common subset `[b_k1]`
    //    colocates BOTH consumers in 1 shared Hash exchange instead of 2 separate exchanges.
    let subset_agg_schema = Schema::new(vec![
        Field::new("b_k1", DataType::Int64, true).with_qualifier("agg"),
        Field::new("b_k3", DataType::Int64, true).with_qualifier("agg"),
        Field::new("sum_v", DataType::Int64, true).with_qualifier("agg"),
    ]);
    let consumer_agg = L::Aggregate {
        input: Box::new(L::CteRef {
            id: 2,
            schema: base_schema.clone(),
        }),
        group_exprs: vec![col("b_k1"), col("b_k3")],
        aggr_exprs: vec![goose_ir::sum(col("b_v"))],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: subset_agg_schema.clone(),
    };
    let subset_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 2,
            plan: L::TableScan(TableScanSpec::new("base_fact", base_schema.clone())),
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(L::Join {
                left: Box::new(L::CteRef {
                    id: 2,
                    schema: base_schema.clone(),
                }),
                right: Box::new(L::TableScan(TableScanSpec::new(
                    "big_probe",
                    big_schema.clone(),
                ))),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(col("b_k1").eq(col("p_k1")).and(col("b_k2").eq(col("p_k2")))),
                schema: base_schema.merge(&big_schema),
            }),
            right: Box::new(consumer_agg),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("b_k1").eq(goose_ir::qualified_col("agg", "b_k1"))),
            schema: base_schema.merge(&big_schema).merge(&subset_agg_schema),
        }),
    };
    struct NdvStats;
    impl goose_ir::StatisticsProvider for NdvStats {
        fn table_stats(&self, _: &str) -> Option<goose_ir::TableStatistics> {
            None
        }

        fn column_stats(&self, _: &str, column: &str) -> Option<goose_ir::ColumnStatistics> {
            let distinct = match column {
                "b_k1" | "p_k1" => 128,
                "b_k2" | "p_k2" => 13,
                "b_k3" | "p_k3" => 11,
                "b_bool" | "p_bool" => 2,
                _ => return None,
            };
            Some(goose_ir::ColumnStatistics {
                distinct_count: Some(goose_ir::stats::Estimate::Exact {
                    value: distinct,
                    source: goose_ir::stats::Provenance::Catalog,
                }),
                ..Default::default()
            })
        }
    }

    let subset_logical = bind_test_plan(subset_logical);
    let sub_1w = PhysicalPlanner::new_with_stats(&cfg_1w, &catalog, Some(&NdvStats))
        .plan(&subset_logical)
        .unwrap();
    let sub_4w = PhysicalPlanner::new_with_stats(&cfg_4w_no_bcast, &catalog, Some(&NdvStats))
        .plan(&subset_logical)
        .unwrap();
    let sub_tree = sub_4w.display_tree();
    assert!(
        sub_tree.contains("ShuffleExchangeExec: Hash([b_k1], 4)"),
        "expected shared CTE pre-partitioned on common subset [b_k1]:\n{sub_tree}"
    );
    let PhysicalPlan::WithCtes { ctes: sub_ctes, .. } = &sub_4w else {
        panic!("expected WithCtes");
    };
    assert!(
        matches!(
            &sub_ctes[0].plan,
            PhysicalPlan::Exchange {
                partitioning: Partitioning::Hash(keys, 4),
                ..
            } if keys.len() == 1
        ),
        "expected CTE body wrapped in single-key Hash([k1], 4):\n{sub_tree}"
    );
    verify_plan_layouts(&sub_4w, 4, &catalog).unwrap();
    let (sub_rows_1w, _) = Coordinator::execute(&sub_1w, &cfg_1w, &catalog).unwrap();
    let (sub_rows_4w, _) = Coordinator::execute(&sub_4w, &cfg_4w_no_bcast, &catalog).unwrap();
    assert_eq!(sorted_rows(&sub_rows_4w), sorted_rows(&sub_rows_1w));

    // 3. Cost-weighted soft preference: HashAgg CTE on `(p_k1, p_k2)` with two heavily filtered
    //    `p_k1` consumers vs one unfiltered `p_k2` consumer must prefer `p_k2` (larger saved bytes)
    //    over unweighted count (`p_k1`).
    let agg_cte_schema = Schema::new(vec![
        Field::new("p_k1", DataType::Int64, true),
        Field::new("p_k2", DataType::Int64, true),
        Field::new("p_flag", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ]);
    let agg_cte_plan = L::Aggregate {
        input: Box::new(L::TableScan(TableScanSpec::new(
            "big_probe",
            big_schema.clone(),
        ))),
        group_exprs: vec![col("p_k1"), col("p_k2"), col("p_flag")],
        aggr_exprs: vec![goose_ir::sum(col("p_v"))],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: agg_cte_schema.clone(),
    };
    let tiny_k1 = |alias: &str, v1: i64, v2: i64| -> L {
        L::Filter {
            input: Box::new(L::CteRef {
                id: 3,
                schema: agg_cte_schema.with_qualifier(alias),
            }),
            predicate: binary(
                binary(col("p_flag"), BinaryOp::Eq, lit(v1)),
                BinaryOp::And,
                binary(col("p_k1"), BinaryOp::Eq, lit(v2)),
            ),
        }
    };
    let k1_pair_schema = agg_cte_schema
        .with_qualifier("t1")
        .merge(&agg_cte_schema.with_qualifier("t2"));
    let k1_pair_proj_schema = Schema::new(vec![
        Field::new("t1_k2", DataType::Int64, true),
        Field::new("t1_s", DataType::Int64, true),
    ]);
    let k1_pair = L::Project {
        input: Box::new(L::Join {
            left: Box::new(tiny_k1("t1", 1, 2)),
            right: Box::new(tiny_k1("t2", 2, 2)),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(
                goose_ir::qualified_col("t1", "p_k1").eq(goose_ir::qualified_col("t2", "p_k1")),
            ),
            schema: k1_pair_schema,
        }),
        exprs: vec![
            goose_ir::col_typed(Some("t1".into()), "p_k2", DataType::Int64),
            goose_ir::col_typed(Some("t1".into()), "s", DataType::Int64),
        ],
        schema: k1_pair_proj_schema.clone(),
    };
    let big_k2_schema = Schema::new(vec![
        Field::new("p_k2", DataType::Int64, true),
        Field::new("tot", DataType::Int64, true),
    ]);
    let big_k2 = L::Aggregate {
        input: Box::new(L::CteRef {
            id: 3,
            schema: agg_cte_schema.clone(),
        }),
        group_exprs: vec![col("p_k2")],
        aggr_exprs: vec![goose_ir::sum(col("s"))],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: big_k2_schema.clone(),
    };
    let weighted_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 3,
            plan: agg_cte_plan,
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(k1_pair),
            right: Box::new(big_k2),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("t1_k2").eq(col("p_k2"))),
            schema: k1_pair_proj_schema.merge(&big_k2_schema),
        }),
    };
    let weighted_logical = bind_test_plan(weighted_logical);
    let weighted_4w = PhysicalPlanner::new(&cfg_4w_no_bcast, &catalog)
        .plan(&weighted_logical)
        .unwrap();
    let weighted_tree = weighted_4w.display_tree();
    assert!(
        weighted_tree.contains("ShuffleExchangeExec: Hash([p_k2], 4)"),
        "cost-weighted CTE preference must pick unfiltered [p_k2] over filtered [p_k1]:\n{weighted_tree}"
    );
    verify_plan_layouts(&weighted_4w, 4, &catalog).unwrap();

    // 4. Negative cost guard: heavily filtered consumers (`p_flag = 1 AND p_k2 = 3`) must NOT
    //    trigger wasteful pre-partitioning of the full Scan CTE.
    let filtered_ref = |alias: &str, fval: i64| -> L {
        L::Filter {
            input: Box::new(L::CteRef {
                id: 4,
                schema: big_schema.with_qualifier(alias),
            }),
            predicate: binary(
                binary(col("p_flag"), BinaryOp::Eq, lit(fval)),
                BinaryOp::And,
                binary(col("p_k2"), BinaryOp::Eq, lit(3i64)),
            ),
        }
    };
    let filtered_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 4,
            plan: L::TableScan(TableScanSpec::new("big_probe", big_schema.clone())),
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(filtered_ref("f1", 1)),
            right: Box::new(filtered_ref("f2", 2)),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(
                goose_ir::qualified_col("f1", "p_k1").eq(goose_ir::qualified_col("f2", "p_k1")),
            ),
            schema: big_schema
                .with_qualifier("f1")
                .merge(&big_schema.with_qualifier("f2")),
        }),
    };
    let filtered_logical = bind_test_plan(filtered_logical);
    let filtered_4w = PhysicalPlanner::new(&cfg_4w_no_bcast, &catalog)
        .plan(&filtered_logical)
        .unwrap();
    let PhysicalPlan::WithCtes {
        ctes: filtered_ctes,
        ..
    } = &filtered_4w
    else {
        panic!("expected WithCtes");
    };
    assert!(
        !matches!(&filtered_ctes[0].plan, PhysicalPlan::Exchange { .. }),
        "heavily filtered consumers must not trigger full-CTE pre-partition:\n{}",
        filtered_4w.display_tree()
    );
    verify_plan_layouts(&filtered_4w, 4, &catalog).unwrap();

    // 5. Shared Broadcast pre-materialization: small CTE referenced strictly on the right build
    //    side of two large joins broadcasts ONCE in the shared stage (1 Broadcast total instead of
    //    2) with exact 1w/4w parity (zero row duplication).
    let mut cfg_4w_bcast = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w_bcast.broadcast_threshold_bytes = 1024 * 1024;

    let first_join = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "big_probe",
            big_schema.clone(),
        ))),
        right: Box::new(L::CteRef {
            id: 5,
            schema: small_schema.clone(),
        }),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("p_k1").eq(col("d_k1"))),
        schema: big_schema.merge(&small_schema),
    };
    let shared_bcast_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 5,
            plan: L::TableScan(TableScanSpec::new("small_dim", small_schema.clone())),
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(first_join),
            right: Box::new(L::CteRef {
                id: 5,
                schema: small_schema.with_qualifier("d2"),
            }),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: Some(col("p_k2").eq(goose_ir::qualified_col("d2", "d_k2"))),
            schema: big_schema
                .merge(&small_schema)
                .merge(&small_schema.with_qualifier("d2")),
        }),
    };
    let shared_bcast_logical = bind_test_plan(shared_bcast_logical);
    let bcast_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan(&shared_bcast_logical)
        .unwrap();
    let bcast_4w = PhysicalPlanner::new(&cfg_4w_bcast, &catalog)
        .plan(&shared_bcast_logical)
        .unwrap();
    let bcast_tree = bcast_4w.display_tree();
    assert_eq!(
        bcast_tree.matches("ShuffleExchangeExec: Broadcast").count(),
        1,
        "small multi-ref build CTE must broadcast once in shared stage:\n{bcast_tree}"
    );
    verify_plan_layouts(&bcast_4w, 4, &catalog).unwrap();
    let (bcast_rows_1w, _) = Coordinator::execute(&bcast_1w, &cfg_1w, &catalog).unwrap();
    let (bcast_rows_4w, _) = Coordinator::execute(&bcast_4w, &cfg_4w_bcast, &catalog).unwrap();
    assert_eq!(sorted_rows(&bcast_rows_4w), sorted_rows(&bcast_rows_1w));

    // Safety guard: if the same small CTE is ALSO consumed on a non-broadcast probe/aggregate
    // side, it must NOT pre-broadcast (which would duplicate rows by num_workers).
    let unsafe_bcast_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 6,
            plan: L::TableScan(TableScanSpec::new("small_dim", small_schema.clone())),
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(alias_ref(6, &small_schema, "probe_cte")),
            right: Box::new(alias_ref(6, &small_schema, "build_cte")),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: Some(
                goose_ir::qualified_col("probe_cte", "d_k1")
                    .eq(goose_ir::qualified_col("build_cte", "d_k1")),
            ),
            schema: small_schema
                .with_qualifier("probe_cte")
                .merge(&small_schema.with_qualifier("build_cte")),
        }),
    };
    let unsafe_bcast_logical = bind_test_plan(unsafe_bcast_logical);
    let unsafe_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan(&unsafe_bcast_logical)
        .unwrap();
    let unsafe_4w = PhysicalPlanner::new(&cfg_4w_bcast, &catalog)
        .plan(&unsafe_bcast_logical)
        .unwrap();
    let PhysicalPlan::WithCtes {
        ctes: unsafe_ctes, ..
    } = &unsafe_4w
    else {
        panic!("expected WithCtes");
    };
    assert!(
        !matches!(
            &unsafe_ctes[0].plan,
            PhysicalPlan::Exchange {
                partitioning: Partitioning::Broadcast,
                ..
            }
        ),
        "CTE with probe-side reference must never pre-broadcast:\n{}",
        unsafe_4w.display_tree()
    );
    verify_plan_layouts(&unsafe_4w, 4, &catalog).unwrap();
    let (unsafe_rows_1w, _) = Coordinator::execute(&unsafe_1w, &cfg_1w, &catalog).unwrap();
    let (unsafe_rows_4w, _) = Coordinator::execute(&unsafe_4w, &cfg_4w_bcast, &catalog).unwrap();
    assert_eq!(sorted_rows(&unsafe_rows_4w), sorted_rows(&unsafe_rows_1w));

    // 6. Safety guard: `Filter(CteRef)` on the right build side of two joins must NOT pre-broadcast
    //    the unfiltered CTE (avoids `LayoutRepair` on physical unary operators and wasted wire).
    let filtered_build = |id: u64, flag_val: i64| -> L {
        L::Filter {
            input: Box::new(L::CteRef {
                id,
                schema: small_schema.clone(),
            }),
            predicate: binary(col("d_flag"), BinaryOp::Eq, lit(flag_val)),
        }
    };
    let filtered_bcast_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 7,
            plan: L::TableScan(TableScanSpec::new("small_dim", small_schema.clone())),
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(L::Join {
                left: Box::new(L::TableScan(TableScanSpec::new(
                    "big_probe",
                    big_schema.clone(),
                ))),
                right: Box::new(filtered_build(7, 1)),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(col("p_k1").eq(col("d_k1"))),
                schema: big_schema.merge(&small_schema),
            }),
            right: Box::new(filtered_build(7, 2)),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: Some(col("p_k2").eq(col("d_k2"))),
            schema: big_schema.merge(&small_schema).merge(&small_schema),
        }),
    };
    let filtered_bcast_logical = bind_test_plan(filtered_bcast_logical);
    let fb_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan(&filtered_bcast_logical)
        .unwrap();
    let fb_4w = PhysicalPlanner::new(&cfg_4w_bcast, &catalog)
        .plan(&filtered_bcast_logical)
        .unwrap();
    let PhysicalPlan::WithCtes { ctes: fb_ctes, .. } = &fb_4w else {
        panic!("expected WithCtes");
    };
    assert!(
        !matches!(
            &fb_ctes[0].plan,
            PhysicalPlan::Exchange {
                partitioning: Partitioning::Broadcast,
                ..
            }
        ),
        "Filter(CteRef) build consumers must not pre-broadcast CTE:\n{}",
        fb_4w.display_tree()
    );
    verify_plan_layouts(&fb_4w, 4, &catalog).unwrap();
    let (fb_rows_1w, _) = Coordinator::execute(&fb_1w, &cfg_1w, &catalog).unwrap();
    let (fb_rows_4w, _) = Coordinator::execute(&fb_4w, &cfg_4w_bcast, &catalog).unwrap();
    assert_eq!(sorted_rows(&fb_rows_4w), sorted_rows(&fb_rows_1w));

    // 7. Shared Broadcast CTE joined against an already Hash-partitioned probe (`HashAgg(p_k1) JOIN
    //    small_cte` + `big_probe JOIN small_cte`): `join.rs` reuses the already-broadcasted build
    //    directly with zero `LayoutRepair` and exact 1w/4w parity.
    let hashed_probe_schema = Schema::new(vec![
        Field::new("p_k1", DataType::Int64, true),
        Field::new("p_k2", DataType::Int64, true),
        Field::new("p_sum", DataType::Int64, true),
    ]);
    let hashed_probe = L::Aggregate {
        input: Box::new(L::TableScan(TableScanSpec::new(
            "big_probe",
            big_schema.clone(),
        ))),
        group_exprs: vec![col("p_k1"), col("p_k2")],
        aggr_exprs: vec![goose_ir::sum(col("p_v"))],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: hashed_probe_schema.clone(),
    };
    let hashed_bcast_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 8,
            plan: L::TableScan(TableScanSpec::new("small_dim", small_schema.clone())),
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(L::Join {
                left: Box::new(hashed_probe),
                right: Box::new(L::CteRef {
                    id: 8,
                    schema: small_schema.clone(),
                }),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(col("p_k1").eq(col("d_k1"))),
                schema: hashed_probe_schema.merge(&small_schema),
            }),
            right: Box::new(L::CteRef {
                id: 8,
                schema: small_schema.with_qualifier("d2"),
            }),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: Some(col("p_k2").eq(goose_ir::qualified_col("d2", "d_k2"))),
            schema: hashed_probe_schema
                .merge(&small_schema)
                .merge(&small_schema.with_qualifier("d2")),
        }),
    };
    let hashed_bcast_logical = bind_test_plan(hashed_bcast_logical);
    let hb_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
        .plan(&hashed_bcast_logical)
        .unwrap();
    let hb_4w = PhysicalPlanner::new(&cfg_4w_bcast, &catalog)
        .plan(&hashed_bcast_logical)
        .unwrap();
    let hb_tree = hb_4w.display_tree();
    assert_eq!(
        hb_tree.matches("ShuffleExchangeExec: Broadcast").count(),
        1,
        "shared Broadcast CTE joined with hashed probe must reuse single Broadcast:\n{hb_tree}"
    );
    verify_plan_layouts(&hb_4w, 4, &catalog).unwrap();
    let (hb_rows_1w, _) = Coordinator::execute(&hb_1w, &cfg_1w, &catalog).unwrap();
    let (hb_rows_4w, _) = Coordinator::execute(&hb_4w, &cfg_4w_bcast, &catalog).unwrap();
    assert_eq!(sorted_rows(&hb_rows_4w), sorted_rows(&hb_rows_1w));

    // 8. Low-NDV skew guard: two consumers sharing only a `Boolean` column (`(b_bool, b_k2)` and
    //    `(b_bool, b_k3)`) must NOT synthesize `[b_bool]` as a shared subset pre-partition.
    let skew_agg_schema = Schema::new(vec![
        Field::new("b_bool", DataType::Boolean, false).with_qualifier("agg"),
        Field::new("b_k3", DataType::Int64, true).with_qualifier("agg"),
        Field::new("sum_v", DataType::Int64, true).with_qualifier("agg"),
    ]);
    let skew_logical = L::WithCtes {
        ctes: vec![CteDef {
            id: 9,
            plan: L::TableScan(TableScanSpec::new("base_fact", base_schema.clone())),
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(L::Join {
                left: Box::new(L::CteRef {
                    id: 9,
                    schema: base_schema.clone(),
                }),
                right: Box::new(L::TableScan(TableScanSpec::new(
                    "big_probe",
                    big_schema.clone(),
                ))),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(
                    col("b_bool")
                        .eq(col("p_bool"))
                        .and(col("b_k2").eq(col("p_k2"))),
                ),
                schema: base_schema.merge(&big_schema),
            }),
            right: Box::new(L::Aggregate {
                input: Box::new(L::CteRef {
                    id: 9,
                    schema: base_schema.clone(),
                }),
                group_exprs: vec![col("b_bool"), col("b_k3")],
                aggr_exprs: vec![goose_ir::sum(col("b_v"))],
                grouping_sets: vec![],
                default_groups: vec![],
                schema: skew_agg_schema.clone(),
            }),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("b_k3").eq(goose_ir::qualified_col("agg", "b_k3"))),
            schema: base_schema.merge(&big_schema).merge(&skew_agg_schema),
        }),
    };
    let skew_logical = bind_test_plan(skew_logical);
    let skew_4w = PhysicalPlanner::new_with_stats(&cfg_4w_no_bcast, &catalog, Some(&NdvStats))
        .plan(&skew_logical)
        .unwrap();
    let PhysicalPlan::WithCtes {
        ctes: skew_ctes, ..
    } = &skew_4w
    else {
        panic!("expected WithCtes");
    };
    assert!(
        !matches!(&skew_ctes[0].plan, PhysicalPlan::Exchange { .. }),
        "low-NDV Boolean subset must not trigger shared CTE pre-partition:\n{}",
        skew_4w.display_tree()
    );
    verify_plan_layouts(&skew_4w, 4, &catalog).unwrap();
}

#[test]
fn ssa_cte_ref_prune_remaps_hash_partitioning_for_verify() {
    use goose_ir::ColumnId;
    use goose_ir::col_with_id;

    let make_schema = |base: u32| {
        Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(base)),
            Field::new("v", DataType::Int64, false).with_id(ColumnId(base + 1)),
            Field::new("extra", DataType::Int64, false).with_id(ColumnId(base + 2)),
        ])
    };
    let prod_schema = make_schema(1);
    let c1_schema = make_schema(10);
    let c2_schema = make_schema(20);

    let mut catalog = HashMap::new();
    catalog.insert(
        "t".to_string(),
        Arc::new(MockTable {
            name: "t",
            schema: prod_schema.clone(),
            rows: 500_000,
            bytes: 50_000_000,
            ndvs: Vec::new(),
            eq_rows: Vec::new(),
        }) as Arc<dyn TableSource>,
    );

    let cte_plan = L::Aggregate {
        input: Box::new(L::TableScan(TableScanSpec::new("t", prod_schema.clone()))),
        group_exprs: vec![
            col_with_id(ColumnId(1), None, "k", DataType::Int64),
            col_with_id(ColumnId(2), None, "v", DataType::Int64),
            col_with_id(ColumnId(3), None, "extra", DataType::Int64),
        ],
        aggr_exprs: vec![],
        grouping_sets: vec![],
        default_groups: vec![],
        schema: prod_schema,
    };
    // Consumer 1 keeps only (k, v), forcing `restore_cte_layouts` to wrap CteRef in a Project
    // and swap CteRef.schema from consumer SSA ColumnIds to shared producer ColumnIds.
    let c1_k = col_with_id(ColumnId(10), None, "k", DataType::Int64);
    let c1_v = col_with_id(ColumnId(11), None, "v", DataType::Int64);
    let c2_k = col_with_id(ColumnId(20), None, "k", DataType::Int64);
    let c2_extra = col_with_id(ColumnId(22), None, "extra", DataType::Int64);

    let left = L::Project {
        input: Box::new(L::CteRef {
            id: 1,
            schema: c1_schema,
        }),
        exprs: vec![c1_k.clone(), c1_v.clone()],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(10)),
            Field::new("v", DataType::Int64, false).with_id(ColumnId(11)),
        ]),
    };
    let right = L::Project {
        input: Box::new(L::CteRef {
            id: 1,
            schema: c2_schema,
        }),
        exprs: vec![c2_k.clone(), c2_extra.clone()],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false).with_id(ColumnId(20)),
            Field::new("extra", DataType::Int64, false).with_id(ColumnId(22)),
        ]),
    };
    let join_schema = left.schema().merge(&right.schema());
    let logical = L::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            plan: cte_plan,
            materialized: true,
        }],
        body: Box::new(L::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(c1_k.eq(c2_k)),
            schema: join_schema,
        }),
    };

    let mut cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg.broadcast_threshold_bytes = 0;
    let plan = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&bind_test_plan(logical))
        .unwrap();
    plan.verify_for_workers(4).unwrap_or_else(|e| {
        panic!(
            "SSA CteRef partitioning remap failed verify: {e}\n{}",
            plan.display_tree()
        )
    });
    crate::distributed::verify_plan_layouts(&plan, 4, &catalog).unwrap();
}

#[test]
fn local_inner_join_flips_duplicate_column_names_with_bound_ids_and_residual() {
    use goose_ir::ColumnId;
    use goose_ir::col_with_id;

    let a_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("tag", DataType::Int64, false).with_id(ColumnId(2)),
    ]);
    let b_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(3)),
        Field::new("tag", DataType::Int64, false).with_id(ColumnId(4)),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false).with_id(ColumnId(5)),
        Field::new("tag", DataType::Int64, false).with_id(ColumnId(6)),
        Field::new("pad1", DataType::Utf8, false).with_id(ColumnId(7)),
        Field::new("pad2", DataType::Utf8, false).with_id(ColumnId(8)),
    ]);

    let a_rows = 24usize;
    let r_rows = 600usize;
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "small_a".into(),
        memory_table(
            "small_a",
            &a_schema,
            vec![
                (0..a_rows as i64).map(ScalarValue::Int64).collect(),
                (0..a_rows as i64)
                    .map(|i| ScalarValue::Int64(i % 3))
                    .collect(),
            ],
        ),
    );
    catalog.insert(
        "small_b".into(),
        memory_table(
            "small_b",
            &b_schema,
            vec![
                (0..a_rows as i64).map(ScalarValue::Int64).collect(),
                (0..a_rows as i64)
                    .map(|i| ScalarValue::Int64((i + 1) % 3))
                    .collect(),
            ],
        ),
    );
    catalog.insert(
        "wide_r".into(),
        memory_table(
            "wide_r",
            &r_schema,
            vec![
                (0..r_rows as i64)
                    .map(|i| ScalarValue::Int64(i % 40))
                    .collect(),
                (0..r_rows as i64)
                    .map(|i| ScalarValue::Int64(i % 4))
                    .collect(),
                (0..r_rows)
                    .map(|i| ScalarValue::Utf8(format!("payload_a_{i:04}_{}", "x".repeat(32))))
                    .collect(),
                (0..r_rows)
                    .map(|i| ScalarValue::Utf8(format!("payload_b_{i:04}_{}", "y".repeat(32))))
                    .collect(),
            ],
        ),
    );

    // Left subtree intentionally exposes duplicate column names ("k", "tag") with unique bound IDs.
    let left_schema = a_schema.merge(&b_schema);
    let left_sub = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new(
            "small_a",
            a_schema.clone(),
        ))),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "small_b",
            b_schema.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(
            col_with_id(ColumnId(1), None, "k", DataType::Int64).eq(col_with_id(
                ColumnId(3),
                None,
                "k",
                DataType::Int64,
            )),
        ),
        schema: left_schema.clone(),
    };
    let right_sub = L::TableScan(TableScanSpec::new("wide_r", r_schema.clone()));
    let top_schema = left_schema.merge(&r_schema);
    // Equi-key uses the *second* duplicate "k" column (renamed to "__build_2") plus a
    // symmetric residual referencing colliding "tag" columns on both sides.
    let eq_cond = col_with_id(ColumnId(3), None, "k", DataType::Int64).eq(col_with_id(
        ColumnId(5),
        None,
        "rk",
        DataType::Int64,
    ));
    let residual = col_with_id(ColumnId(2), None, "tag", DataType::Int64).neq(col_with_id(
        ColumnId(6),
        None,
        "tag",
        DataType::Int64,
    ));
    let logical = L::Join {
        left: Box::new(left_sub),
        right: Box::new(right_sub),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(eq_cond.and(residual)),
        schema: top_schema,
    };

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let flipped_plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    flipped_plan.verify().unwrap();
    assert_eq!(flipped_plan.schema(), logical.schema());
    let PhysicalPlan::Project { input, .. } = &flipped_plan else {
        panic!(
            "expected flipped Project over HashJoin, got:\n{}",
            flipped_plan.display_tree()
        );
    };
    let PhysicalPlan::HashJoin { left, right, .. } = input.as_ref() else {
        panic!("expected HashJoin, got:\n{}", flipped_plan.display_tree());
    };
    assert!(
        left.display_tree().contains("wide_r") && right.display_tree().contains("small_a"),
        "expected wide_r on probe and duplicate-name left subtree on build:\n{}",
        flipped_plan.display_tree()
    );

    // Compare against the unflipped orientation (via plan override) for exact row parity.
    let mut no_flip_cfg = cfg.clone();
    no_flip_cfg.plan_overrides.flip_join_build = true;
    let unflipped_plan = PhysicalPlanner::new(&no_flip_cfg, &catalog)
        .plan(&logical)
        .unwrap();
    let expected = sorted_rows(&unflipped_plan, &no_flip_cfg, &catalog);
    let actual = sorted_rows(&flipped_plan, &cfg, &catalog);
    assert!(!expected.is_empty());
    assert_eq!(actual, expected);

    // Distributed co-partitioned hash join with renamed duplicate build key must verify
    // strict layouts and match local execution row-for-row.
    let mut dist_cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    dist_cfg.broadcast_threshold_bytes = 0;
    let dist_plan = PhysicalPlanner::new(&dist_cfg, &catalog)
        .plan_for_workers(&logical, 4)
        .unwrap();
    dist_plan.verify_for_workers(4).unwrap();
    crate::distributed::verify_plan_layouts(&dist_plan, 4, &catalog).unwrap();
    assert_eq!(sorted_rows(&dist_plan, &dist_cfg, &catalog), expected);
}

#[test]
fn local_inner_join_skips_flip_when_duplicate_names_are_unbound() {
    let a_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("tag", DataType::Int64, false),
    ]);
    let b_schema = Schema::new(vec![
        Field::new("k2", DataType::Int64, false),
        Field::new("tag", DataType::Int64, false),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("pad1", DataType::Utf8, false),
        Field::new("pad2", DataType::Utf8, false),
    ]);

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "small_a".into(),
        Arc::new(MockTable {
            name: "small_a",
            schema: a_schema.clone(),
            rows: 50,
            bytes: 1_000,
            ndvs: Vec::new(),
            eq_rows: Vec::new(),
        }),
    );
    catalog.insert(
        "small_b".into(),
        Arc::new(MockTable {
            name: "small_b",
            schema: b_schema.clone(),
            rows: 50,
            bytes: 1_000,
            ndvs: Vec::new(),
            eq_rows: Vec::new(),
        }),
    );
    catalog.insert(
        "wide_r".into(),
        Arc::new(MockTable {
            name: "wide_r",
            schema: r_schema.clone(),
            rows: 50_000,
            bytes: 8_000_000,
            ndvs: Vec::new(),
            eq_rows: Vec::new(),
        }),
    );

    let left_schema = a_schema.merge(&b_schema);
    let left_sub = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new("small_a", a_schema))),
        right: Box::new(L::TableScan(TableScanSpec::new("small_b", b_schema))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("k").eq(col("k2"))),
        schema: left_schema.clone(),
    };
    let right_sub = L::TableScan(TableScanSpec::new("wide_r", r_schema.clone()));
    let logical = L::Join {
        left: Box::new(left_sub),
        right: Box::new(right_sub),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("k").eq(col("rk"))),
        schema: left_schema.merge(&r_schema),
    };

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let err = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&logical)
        .unwrap_err();
    assert!(
        err.message.contains("Physical plan verification failed"),
        "unbound join plan must fail physical verification, got: {err}"
    );
}

#[test]
fn bushy_inner_join_guards_tiny_right_join_and_allows_decisive_width_flip() {
    let mk_narrow = |k: &str, v: &str| {
        Schema::new(vec![
            Field::new(k, DataType::Int64, false),
            Field::new(v, DataType::Int64, false),
        ])
    };
    let mk_wide = |k: &str| {
        Schema::new(vec![
            Field::new(k, DataType::Int64, false),
            Field::new("p1", DataType::Utf8, false),
            Field::new("p2", DataType::Utf8, false),
            Field::new("p3", DataType::Utf8, false),
            Field::new("p4", DataType::Utf8, false),
        ])
    };

    let la = mk_narrow("la_k", "la_v");
    let lb = mk_narrow("lb_k", "lb_v");
    let ra_tiny = mk_narrow("ra_k", "ra_v");
    let rb_tiny = mk_narrow("rb_k", "rb_v");
    let ra_wide = mk_wide("wa_k");
    let rb_wide = mk_narrow("wb_k", "wb_v");

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    for (name, schema, rows, bytes) in [
        ("la", la.clone(), 20, 320),
        ("lb", lb.clone(), 20, 320),
        ("ra_tiny", ra_tiny.clone(), 50, 1_600),
        ("rb_tiny", rb_tiny.clone(), 50, 1_600),
        ("la_med", la.clone(), 5_000, 80_000),
        ("lb_med", lb.clone(), 5_000, 80_000),
        ("ra_wide", ra_wide.clone(), 20_000, 6_000_000),
        ("rb_wide", rb_wide.clone(), 20_000, 320_000),
    ] {
        catalog.insert(
            name.into(),
            Arc::new(MockTable {
                name,
                schema,
                rows,
                bytes,
                ndvs: Vec::new(),
                eq_rows: Vec::new(),
            }),
        );
    }

    let cfg = ExecutionConfig::default().with_num_drivers(2);

    // Case 1: tiny bushy right join (< 256 KiB) must NOT flip even if left estimates smaller.
    let left_tiny = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new("la", la.clone()))),
        right: Box::new(L::TableScan(TableScanSpec::new("lb", lb.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("la_v").eq(col("lb_v"))),
        schema: la.merge(&lb),
    };
    let right_tiny = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new("ra_tiny", ra_tiny.clone()))),
        right: Box::new(L::TableScan(TableScanSpec::new("rb_tiny", rb_tiny.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("ra_v").eq(col("rb_v"))),
        schema: ra_tiny.merge(&rb_tiny),
    };
    let tiny_bushy = bind_test_plan(L::Join {
        left: Box::new(left_tiny),
        right: Box::new(right_tiny),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("la_k").eq(col("ra_k"))),
        schema: la.merge(&lb).merge(&ra_tiny).merge(&rb_tiny),
    });
    let tiny_plan = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&tiny_bushy)
        .unwrap();
    let PhysicalPlan::HashJoin { left, right, .. } = &tiny_plan else {
        panic!(
            "tiny bushy right join should stay unflipped, got:\n{}",
            tiny_plan.display_tree()
        );
    };
    assert!(
        left.display_tree().contains("la") && right.display_tree().contains("ra_tiny"),
        "expected tiny right join to remain on build:\n{}",
        tiny_plan.display_tree()
    );

    // Distributed mode must likewise keep the tiny bushy right join on BroadcastRight.
    let cfg_4w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let tiny_plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&tiny_bushy, 4)
        .unwrap();
    let PhysicalPlan::HashJoin { left, right, .. } = &tiny_plan_4w else {
        panic!(
            "tiny bushy right join should stay BroadcastRight in distributed mode, got:\n{}",
            tiny_plan_4w.display_tree()
        );
    };
    assert!(
        left.display_tree().contains("la") && right.display_tree().contains("ra_tiny"),
        "expected tiny right join to remain BroadcastRight:\n{}",
        tiny_plan_4w.display_tree()
    );

    // Case 2: large wide bushy right join (>= 256 KiB, > 3x cost win) SHOULD still flip.
    let left_med = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new("la_med", la.clone()))),
        right: Box::new(L::TableScan(TableScanSpec::new("lb_med", lb.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("la_v").eq(col("lb_v"))),
        schema: la.merge(&lb),
    };
    let right_wide = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new("ra_wide", ra_wide.clone()))),
        right: Box::new(L::TableScan(TableScanSpec::new("rb_wide", rb_wide.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("wa_k").eq(col("wb_k"))),
        schema: ra_wide.merge(&rb_wide),
    };
    let wide_bushy = bind_test_plan(L::Join {
        left: Box::new(left_med),
        right: Box::new(right_wide),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col("la_k").eq(col("wa_k"))),
        schema: la.merge(&lb).merge(&ra_wide).merge(&rb_wide),
    });
    let wide_plan = PhysicalPlanner::new(&cfg, &catalog)
        .plan(&wide_bushy)
        .unwrap();
    let PhysicalPlan::Project { input, .. } = &wide_plan else {
        panic!(
            "decisively wider bushy right join should flip, got:\n{}",
            wide_plan.display_tree()
        );
    };
    let PhysicalPlan::HashJoin { left, right, .. } = input.as_ref() else {
        panic!("expected HashJoin, got:\n{}", wide_plan.display_tree());
    };
    assert!(
        left.display_tree().contains("ra_wide") && right.display_tree().contains("la_med"),
        "expected wide right join on probe and narrow left join on build:\n{}",
        wide_plan.display_tree()
    );
}

#[test]
fn left_semi_flip_with_duplicate_names_restores_original_schema_after_pruning() {
    use goose_ir::ColumnId;
    use goose_ir::col_with_id;

    let a_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
        Field::new("tag", DataType::Int64, false).with_id(ColumnId(2)),
    ]);
    let b_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(3)),
        Field::new("tag", DataType::Int64, false).with_id(ColumnId(4)),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false).with_id(ColumnId(5)),
        Field::new("pad", DataType::Utf8, false).with_id(ColumnId(6)),
    ]);

    let a_rows = 16usize;
    let r_rows = 600usize;
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "semi_a".into(),
        memory_table(
            "semi_a",
            &a_schema,
            vec![
                (0..a_rows as i64).map(ScalarValue::Int64).collect(),
                (0..a_rows as i64)
                    .map(|i| ScalarValue::Int64(i * 10))
                    .collect(),
            ],
        ),
    );
    catalog.insert(
        "semi_b".into(),
        memory_table(
            "semi_b",
            &b_schema,
            vec![
                (0..a_rows as i64).map(ScalarValue::Int64).collect(),
                (0..a_rows as i64)
                    .map(|i| ScalarValue::Int64(i * 100))
                    .collect(),
            ],
        ),
    );
    catalog.insert(
        "semi_big".into(),
        memory_table(
            "semi_big",
            &r_schema,
            vec![
                (0..r_rows as i64)
                    .map(|i| ScalarValue::Int64(i % 24))
                    .collect(),
                (0..r_rows)
                    .map(|i| ScalarValue::Utf8(format!("semi_pad_{i:04}_{}", "z".repeat(32))))
                    .collect(),
            ],
        ),
    );

    let left_schema = a_schema.merge(&b_schema);
    let left_sub = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new("semi_a", a_schema.clone()))),
        right: Box::new(L::TableScan(TableScanSpec::new("semi_b", b_schema.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(
            col_with_id(ColumnId(1), None, "k", DataType::Int64).eq(col_with_id(
                ColumnId(3),
                None,
                "k",
                DataType::Int64,
            )),
        ),
        schema: left_schema.clone(),
    };
    let logical = L::Join {
        left: Box::new(left_sub),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "semi_big",
            r_schema.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::LeftSemi),
        condition: Some(
            col_with_id(ColumnId(3), None, "k", DataType::Int64).eq(col_with_id(
                ColumnId(5),
                None,
                "rk",
                DataType::Int64,
            )),
        ),
        schema: left_schema.clone(),
    };

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    plan.verify().unwrap();
    assert!(
        plan.display_tree().contains("HashJoinExec (RightSemi)"),
        "expected LeftSemi -> RightSemi flip:\n{}",
        plan.display_tree()
    );
    assert_eq!(plan.schema(), logical.schema());
    assert!(
        plan.schema()
            .fields
            .iter()
            .all(|f| !f.name.starts_with("__build_")),
        "RightSemi flip must not leak internal __build_ names after pruning: {:?}",
        plan.schema()
    );

    let mut no_flip_cfg = cfg.clone();
    no_flip_cfg.plan_overrides.flip_join_build = true;
    let unflipped = PhysicalPlanner::new(&no_flip_cfg, &catalog)
        .plan(&logical)
        .unwrap();
    let expected = sorted_rows(&unflipped, &no_flip_cfg, &catalog);
    let actual = sorted_rows(&plan, &cfg, &catalog);
    assert!(!expected.is_empty());
    assert_eq!(actual, expected);
}

#[test]
fn distributed_repartition_flip_preserves_cast_hash_key_distribution() {
    use goose_ir::ColumnId;
    use goose_ir::col_with_id;

    // Duplicate "k" columns are Int32 while the wide right key "rk" is Int64, forcing
    // implicit Cast(k AS Int64) hash-exchange keys across the renaming Project.
    let a_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false).with_id(ColumnId(1)),
        Field::new("tag", DataType::Int32, false).with_id(ColumnId(2)),
    ]);
    let b_schema = Schema::new(vec![
        Field::new("k", DataType::Int32, false).with_id(ColumnId(3)),
        Field::new("tag", DataType::Int32, false).with_id(ColumnId(4)),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false).with_id(ColumnId(5)),
        Field::new("tag", DataType::Int32, false).with_id(ColumnId(6)),
        Field::new("pad1", DataType::Utf8, false).with_id(ColumnId(7)),
        Field::new("pad2", DataType::Utf8, false).with_id(ColumnId(8)),
    ]);

    let a_rows = 24usize;
    let r_rows = 600usize;
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "cast_a".into(),
        memory_table(
            "cast_a",
            &a_schema,
            vec![
                (0..a_rows as i32).map(ScalarValue::Int32).collect(),
                (0..a_rows as i32)
                    .map(|i| ScalarValue::Int32(i % 3))
                    .collect(),
            ],
        ),
    );
    catalog.insert(
        "cast_b".into(),
        memory_table(
            "cast_b",
            &b_schema,
            vec![
                (0..a_rows as i32).map(ScalarValue::Int32).collect(),
                (0..a_rows as i32)
                    .map(|i| ScalarValue::Int32((i + 1) % 3))
                    .collect(),
            ],
        ),
    );
    catalog.insert(
        "cast_wide_r".into(),
        memory_table(
            "cast_wide_r",
            &r_schema,
            vec![
                (0..r_rows as i64)
                    .map(|i| ScalarValue::Int64(i % 40))
                    .collect(),
                (0..r_rows as i32)
                    .map(|i| ScalarValue::Int32(i % 4))
                    .collect(),
                (0..r_rows)
                    .map(|i| ScalarValue::Utf8(format!("cast_pad_a_{i:04}_{}", "x".repeat(32))))
                    .collect(),
                (0..r_rows)
                    .map(|i| ScalarValue::Utf8(format!("cast_pad_b_{i:04}_{}", "y".repeat(32))))
                    .collect(),
            ],
        ),
    );

    let left_schema = a_schema.merge(&b_schema);
    let left_sub = L::Join {
        left: Box::new(L::TableScan(TableScanSpec::new("cast_a", a_schema.clone()))),
        right: Box::new(L::TableScan(TableScanSpec::new("cast_b", b_schema.clone()))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(
            col_with_id(ColumnId(1), None, "k", DataType::Int32).eq(col_with_id(
                ColumnId(3),
                None,
                "k",
                DataType::Int32,
            )),
        ),
        schema: left_schema.clone(),
    };
    let eq_cond = col_with_id(ColumnId(3), None, "k", DataType::Int32).eq(col_with_id(
        ColumnId(5),
        None,
        "rk",
        DataType::Int64,
    ));
    let residual = col_with_id(ColumnId(2), None, "tag", DataType::Int32).neq(col_with_id(
        ColumnId(6),
        None,
        "tag",
        DataType::Int32,
    ));
    let logical = L::Join {
        left: Box::new(left_sub),
        right: Box::new(L::TableScan(TableScanSpec::new(
            "cast_wide_r",
            r_schema.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(eq_cond.and(residual)),
        schema: left_schema.merge(&r_schema),
    };

    let cfg_local = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::Local);
    let local_plan = PhysicalPlanner::new(&cfg_local, &catalog)
        .plan_for_workers(&logical, 1)
        .unwrap();
    let expected = sorted_rows(&local_plan, &cfg_local, &catalog);
    assert!(!expected.is_empty());

    let mut cfg_dist = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_dist.broadcast_threshold_bytes = 0;
    let dist_plan = PhysicalPlanner::new(&cfg_dist, &catalog)
        .plan_for_workers(&logical, 4)
        .unwrap();
    let PhysicalPlan::HashJoin { left, right, .. } = find_hash_join(&dist_plan) else {
        unreachable!()
    };
    assert!(
        left.display_tree().contains("cast_wide_r") && right.display_tree().contains("cast_a"),
        "expected flipped distributed join with cast hash key:\n{}",
        dist_plan.display_tree()
    );
    dist_plan.verify_for_workers(4).unwrap_or_else(|e| {
        panic!(
            "flipped cast-key repartition join failed verify_for_workers: {e}\n{}",
            dist_plan.display_tree()
        )
    });
    crate::distributed::verify_plan_layouts(&dist_plan, 4, &catalog).unwrap();
    assert_eq!(sorted_rows(&dist_plan, &cfg_dist, &catalog), expected);
}
