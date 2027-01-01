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
use std::sync::Arc;

use goose_distributed::Coordinator;
use goose_distributed::WorkerNode;
use goose_exec::*;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::count_star;
use goose_ir::lit;
use goose_ir::sum;
use goose_test_kit::ResultPolicy;
use goose_test_kit::comparison::assert_batches_match;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::common::TestDir;
use crate::common::make_batch;

fn has_elided_join(profile: &ExecutionProfile) -> bool {
    let root = profile.root.as_ref().expect("execution profile");
    root.sum_metric(|node| u64::from(node.rf_meta.elided_exact_rf)) > 0
}

#[test]
fn test_exact_rf_semi_join_elision_and_edge_cases() {
    use goose_io::ParquetTableSource;
    use goose_io::write_parquet_file;

    let dir = TestDir::new("exact_rf");

    // Fact table: fk1 (with NULLs), fk2, payload
    let fact_schema = Schema::new(vec![
        Field::new("fk1", DataType::Int32, true),
        Field::new("fk2", DataType::Int32, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let n = 1000usize;
    let fk1: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 10 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i % 20) as i32)
            }
        })
        .collect();
    let fk2: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int32((i % 5) as i32)).collect();
    let vals: Vec<ScalarValue> = (0..n).map(|_| ScalarValue::Int64(1)).collect();
    let fact_batch = make_batch(&fact_schema, vec![fk1, fk2, vals]);
    let fact_path = dir.join("fact.parquet");
    write_parquet_file(&fact_path, &fact_schema, &[fact_batch], 256).unwrap();

    // Dim unique: keys {1, 3, 5, NULL}
    let dim_schema = Schema::new(vec![
        Field::new("dk", DataType::Int32, true),
        Field::new("dtag", DataType::Utf8, false),
    ]);
    let dim_u_batch = make_batch(
        &dim_schema,
        vec![
            vec![
                1.into(),
                3.into(),
                5.into(),
                ScalarValue::Null(DataType::Int32),
            ],
            ["a", "b", "c", "n"].map(ScalarValue::from).to_vec(),
        ],
    );
    let dim_u_path = dir.join("dim_unique.parquet");
    write_parquet_file(&dim_u_path, &dim_schema, &[dim_u_batch], 64).unwrap();

    // Dim duplicate: keys {1, 1, 3, 3, 5, 5} (each key appears TWICE!)
    let dim_d_batch = make_batch(
        &dim_schema,
        vec![
            [1, 1, 3, 3, 5, 5].map(ScalarValue::Int32).to_vec(),
            (0..6).map(|i| ScalarValue::Utf8(format!("d{i}"))).collect(),
        ],
    );
    let dim_d_path = dir.join("dim_dup.parquet");
    write_parquet_file(&dim_d_path, &dim_schema, &[dim_d_batch], 64).unwrap();

    // Second dimension with payload columns and keys 0 and 2.
    let dim2_schema = Schema::new(vec![
        Field::new("dk2", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]);
    let dim2_batch = make_batch(
        &dim2_schema,
        vec![
            [0, 2].map(ScalarValue::Int32).to_vec(),
            ["L0", "L2"].map(ScalarValue::from).to_vec(),
        ],
    );
    let dim2_path = dir.join("dim2.parquet");
    write_parquet_file(&dim2_path, &dim2_schema, &[dim2_batch], 64).unwrap();

    let cat: HashMap<String, Arc<dyn TableSource>> = [
        ("fact", fact_path),
        ("dim_u", dim_u_path),
        ("dim_d", dim_d_path),
        ("dim2", dim2_path),
    ]
    .into_iter()
    .map(|(name, path)| {
        let source = ParquetTableSource::open(name, vec![path]).unwrap();
        (name.to_owned(), Arc::new(source) as Arc<dyn TableSource>)
    })
    .collect();
    let cfg = ExecutionConfig::default().with_num_drivers(4);
    let scan = |name, schema: &Schema| {
        Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            name,
            schema.clone(),
        )))
    };
    // Unique inner and duplicate semi joins may elide. A duplicate inner join
    // must emit both matches; an empty build produces no input rows for SUM.
    for (name, join_type, empty, expected, elided) in [
        ("dim_u", JoinType::Inner, false, Some(150), Some(true)),
        ("dim_d", JoinType::Inner, false, Some(300), Some(false)),
        ("dim_d", JoinType::LeftSemi, false, Some(150), Some(true)),
        ("dim_u", JoinType::Inner, true, None, None),
    ] {
        let mut right = scan(name, &dim_schema);
        if empty {
            right = Box::new(LogicalPlan::Filter {
                input: right,
                predicate: col("dk").eq(lit(999i32)),
            });
        }
        let join = LogicalPlan::Join {
            left: scan("fact", &fact_schema),
            right,
            kind: goose_ir::JoinKind::Regular(join_type),
            condition: Some(col("fk1").eq(col("dk"))),
            schema: if join_type == JoinType::LeftSemi {
                fact_schema.clone()
            } else {
                fact_schema.merge(&dim_schema)
            },
        };
        let plan = LogicalPlan::Aggregate {
            input: Box::new(join),
            group_exprs: vec![],
            grouping_sets: vec![],
            default_groups: vec![],
            aggr_exprs: vec![sum(col("val"))],
            schema: Schema::new(vec![Field::new("SUM(val)", DataType::Int64, true)]),
        };
        let plan = goose_ir::test_support::bind_test_plan(plan);
        let physical = PhysicalPlanner::new(&cfg, &cat).plan(&plan).unwrap();
        let (batches, profile) =
            execute_physical_plan(&physical, &ExecutionContext::local(&cfg, &cat)).unwrap();
        assert_eq!(
            batches[0].get_row(0)[0],
            expected.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
            "{name} {join_type:?}"
        );
        if let Some(elided) = elided {
            assert_eq!(has_elided_join(&profile), elided, "{name} {profile:?}");
        }
    }

    // The first join needs dim2.label. Only the later join with dim_u can elide.
    // Of fk1 values 1, 3 and 5, only 5 also matches dim2 through fk2 = 0.
    let j1_schema = fact_schema.merge(&dim2_schema);
    let j2_schema = j1_schema.merge(&dim_schema);
    let out_d = Schema::new(vec![
        Field::new("label", DataType::Utf8, false),
        Field::new("SUM(val)", DataType::Int64, true),
    ]);
    let plan_d = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::Join {
                left: scan("fact", &fact_schema),
                right: scan("dim2", &dim2_schema),
                kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                condition: Some(col("fk2").eq(col("dk2"))),
                schema: j1_schema,
            }),
            right: scan("dim_u", &dim_schema),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col("fk1").eq(col("dk"))),
            schema: j2_schema,
        }),
        group_exprs: vec![col("label")],
        aggr_exprs: vec![sum(col("val"))],
        schema: out_d.clone(),
    };
    let plan_d = goose_ir::test_support::bind_test_plan(plan_d);
    let phys_d = PhysicalPlanner::new(&cfg, &cat).plan(&plan_d).unwrap();
    let (bs_d, prof_d) =
        execute_physical_plan(&phys_d, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let comb_d = RowVector::concat(Arc::new(out_d), &bs_d).unwrap();
    assert_eq!(comb_d.num_rows, 1);
    assert_eq!(comb_d.get_row(0)[0], ScalarValue::Utf8("L0".into()));
    assert_eq!(comb_d.get_row(0)[1], ScalarValue::Int64(50));
    assert!(has_elided_join(&prof_d));
}

#[test]
fn test_exact_filter_stripping_and_filter_only_column_pruning() {
    use goose_io::ParquetTableSource;
    use goose_io::write_parquet_file;
    use goose_ir::BinaryOp;
    use goose_ir::Expr;

    let dir = TestDir::new("file_filter");

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("cat", DataType::Utf8, true),
        Field::new("price", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]);
    let n = 500usize;
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int32(i as i32)).collect();
    let cats: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 5 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else if i % 2 == 0 {
                ScalarValue::Utf8("A".into())
            } else {
                ScalarValue::Utf8("B".into())
            }
        })
        .collect();
    let prices: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let tags: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(["x", "y", "z"][i % 3].into()))
        .collect();
    let batch = make_batch(&schema, vec![ids, cats, prices, tags]);
    let path = dir.join("items.parquet");
    write_parquet_file(&path, &schema, std::slice::from_ref(&batch), 128).unwrap();

    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "items_pq".into(),
        Arc::new(ParquetTableSource::open("items_pq", vec![path]).unwrap()),
    );
    cat.insert(
        "items_mem".into(),
        Arc::new(MemoryTableSource::new(
            "items_mem",
            schema.clone(),
            vec![batch],
        )),
    );

    let cfg = ExecutionConfig::default().with_num_drivers(4);

    // 1. Exact filter fully stripped & filter-only columns (`cat`, `tag`) pruned from Scan
    //    projection
    let pred_exact = col("cat")
        .eq(lit(ScalarValue::Utf8("A".into())))
        .and(Expr::InList {
            expr: Box::new(col("tag")),
            list: vec![
                lit(ScalarValue::Utf8("x".into())),
                lit(ScalarValue::Utf8("y".into())),
            ],
            negated: false,
        });
    let proj_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("price", DataType::Int64, false),
    ]);
    let make_plan = |tbl: &str, pred: Expr, scan_filters: Vec<Expr>| {
        let mut spec = TableScanSpec::new(tbl, schema.clone());
        spec.filters = scan_filters;
        goose_ir::test_support::bind_test_plan(LogicalPlan::Project {
            input: Box::new(LogicalPlan::Filter {
                input: Box::new(LogicalPlan::TableScan(spec)),
                predicate: pred,
            }),
            exprs: vec![col("id"), col("price")],
            schema: proj_schema.clone(),
        })
    };

    let exact_scan_filters: Vec<_> = goose_ir::split_conjunction_ref(&pred_exact)
        .into_iter()
        .cloned()
        .collect();
    let phys_pq = PhysicalPlanner::new(&cfg, &cat)
        .plan(&make_plan(
            "items_pq",
            pred_exact.clone(),
            exact_scan_filters.clone(),
        ))
        .unwrap();
    let tree_pq = phys_pq.display_tree();
    assert!(
        tree_pq.contains("projection=[id, price]"),
        "Filter-only columns should be pruned from Scan:\n{tree_pq}"
    );

    let phys_mem = PhysicalPlanner::new(&cfg, &cat)
        .plan(&make_plan("items_mem", pred_exact, exact_scan_filters))
        .unwrap();

    let (b_pq, _) = execute_physical_plan(&phys_pq, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let (b_mem, _) =
        execute_physical_plan(&phys_mem, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let r_pq = RowVector::concat(Arc::new(proj_schema.clone()), &b_pq).unwrap();
    let r_mem = RowVector::concat(Arc::new(proj_schema.clone()), &b_mem).unwrap();
    assert_eq!(r_pq.num_rows, r_mem.num_rows);
    assert!(r_pq.num_rows > 0);
    assert_batches_match(&b_mem, &b_pq, &ResultPolicy::unordered());

    // 2. Partial pushdown must still evaluate the residual (price * 2) > 400.
    let pred_partial = col("cat")
        .eq(lit(ScalarValue::Utf8("A".into())))
        .and(Expr::BinaryExpr {
            left: Box::new(Expr::BinaryExpr {
                left: Box::new(col("price")),
                op: BinaryOp::Mul,
                right: Box::new(lit(ScalarValue::Int64(2))),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Gt,
            right: Box::new(lit(ScalarValue::Int64(400))),
            data_type: DataType::Boolean,
        });
    let partial_scan_filters = vec![col("cat").eq(lit(ScalarValue::Utf8("A".into())))];
    let phys_part = PhysicalPlanner::new(&cfg, &cat)
        .plan(&make_plan(
            "items_pq",
            pred_partial.clone(),
            partial_scan_filters.clone(),
        ))
        .unwrap();
    let tree_part = phys_part.display_tree();
    assert!(
        tree_part.contains("projection=[id, price]"),
        "Filter-only exact column `cat` must still be pruned:\n{tree_part}"
    );
    let phys_part_mem = PhysicalPlanner::new(&cfg, &cat)
        .plan(&make_plan("items_mem", pred_partial, partial_scan_filters))
        .unwrap();
    let (bp1, _) = execute_physical_plan(&phys_part, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let (bp2, _) =
        execute_physical_plan(&phys_part_mem, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let rp1 = RowVector::concat(Arc::new(proj_schema.clone()), &bp1).unwrap();
    let rp2 = RowVector::concat(Arc::new(proj_schema), &bp2).unwrap();
    assert_eq!(rp1.num_rows, rp2.num_rows);
    assert_batches_match(&bp2, &bp1, &ResultPolicy::unordered());

    // 3. Zero-column projection with exact filter: SELECT COUNT(*) FROM items_pq WHERE cat = 'A'
    let cnt_schema = Schema::new(vec![Field::new("COUNT(*)", DataType::Int64, false)]);
    let cat_eq_a = col("cat").eq(lit(ScalarValue::Utf8("A".into())));
    let mut cnt_spec = TableScanSpec::new("items_pq", schema);
    cnt_spec.filters = vec![cat_eq_a.clone()];
    let plan_cnt = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(cnt_spec)),
            predicate: cat_eq_a,
        }),
        group_exprs: vec![],
        aggr_exprs: vec![count_star()],
        schema: cnt_schema,
    };
    let plan_cnt = goose_ir::test_support::bind_test_plan(plan_cnt);
    let phys_cnt = PhysicalPlanner::new(&cfg, &cat).plan(&plan_cnt).unwrap();
    assert!(phys_cnt.display_tree().contains("projection=[]"));
    let (bc, _) = execute_physical_plan(&phys_cnt, &ExecutionContext::local(&cfg, &cat)).unwrap();
    // i in 0..500: even (250), minus multiples of 10 (50) => 200 rows!
    assert_eq!(bc[0].get_row(0)[0], ScalarValue::Int64(200));
}

#[test]
fn test_shadowed_join_column_blocks_incorrect_rf_pushdown_and_elision() {
    use goose_io::ParquetTableSource;
    use goose_io::write_parquet_file;

    let dir = TestDir::new("shadowed_rf");

    // Table A(id=100..109, a_k=0..9)
    let a_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("a_k", DataType::Int32, false),
    ]);
    let a_batch = make_batch(
        &a_schema,
        vec![
            (100..110).map(ScalarValue::Int32).collect(),
            (0..10).map(ScalarValue::Int32).collect(),
        ],
    );
    let a_path = dir.join("a.parquet");
    write_parquet_file(&a_path, &a_schema, &[a_batch], 64).unwrap();

    // Table B(b_k=0..9, id=1..10) -> colliding column name `id` with completely different
    // values!
    let b_schema = Schema::new(vec![
        Field::new("b_k", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
    ]);
    let b_batch = make_batch(
        &b_schema,
        vec![
            (0..10).map(ScalarValue::Int32).collect(),
            (1..11).map(ScalarValue::Int32).collect(),
        ],
    );
    // Table C(c_id=1..5) -> matches B.id in {1..5}, NOT A.id (which is 100..109)!
    let c_schema = Schema::new(vec![Field::new("c_id", DataType::Int32, false)]);
    let c_batch = make_batch(&c_schema, vec![(1..6).map(ScalarValue::Int32).collect()]);
    let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    cat.insert(
        "a".into(),
        Arc::new(ParquetTableSource::open("a", vec![a_path]).unwrap()),
    );
    cat.insert(
        "b".into(),
        Arc::new(MemoryTableSource::new("b", b_schema.clone(), vec![b_batch])),
    );
    cat.insert(
        "c".into(),
        Arc::new(MemoryTableSource::new("c", c_schema.clone(), vec![c_batch])),
    );

    // Join 1: A JOIN B ON a_k = b_k, keeping only B.id (via schema/join) -> then Join 2: ON id
    // = c_id! Build PhysicalPlan directly with Join 1's output_projection dropping A.id
    // so Join 2 sees B.id as `id`.
    let j1_out_schema = Schema::new(vec![
        Field::new("a_k", DataType::Int32, false),
        Field::new("id", DataType::Int32, false),
    ]);
    let j1 = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("a", a_schema),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("b", b_schema),
        }),
        join_type: JoinType::Inner,
        on: vec![(col("a_k"), col("b_k"))],
        filter: None,
        schema: j1_out_schema.clone(),
        null_equals_null: Vec::new(),
        output_projection: Some((vec![1], vec![1])), // drops A.id, exposes B.id as `id`
    };
    let j2 = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(j1),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("c", c_schema),
        }),
        join_type: JoinType::LeftSemi,
        on: vec![(col("id"), col("c_id"))],
        filter: None,
        schema: j1_out_schema.clone(),
        null_equals_null: Vec::new(),
        output_projection: None,
    };

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let (batches, profile) =
        execute_physical_plan(&j2, &ExecutionContext::local(&cfg, &cat)).unwrap();
    let combined = RowVector::concat(Arc::new(j1_out_schema), &batches).unwrap();
    // Must match the 5 rows where B.id in {1..5} (previously buggy RF pushed id in {1..5} onto
    // A.id -> 0 rows!)
    assert_eq!(combined.num_rows, 5);
    assert!(
        !has_elided_join(&profile),
        "Shadowed join key `id` must NOT be elided onto base scan A.id!"
    );

    // The independent a_k remains available even though id comes from B.
    let mut composite = j2;
    if let PhysicalPlan::HashJoin { on, .. } = &mut composite {
        on.push((col("a_k"), col("c_id").sub(lit(1i32))));
    }
    let (batches, _) =
        execute_physical_plan(&composite, &ExecutionContext::local(&cfg, &cat)).unwrap();
    assert_eq!(batches.iter().map(|b| b.active_rows()).sum::<usize>(), 5);
}

#[test]
fn custom_morsel_table_source_executes_without_goose_io() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_ir::Expr;
    use goose_ir::count;
    use goose_ir::sum;
    use goose_vector::CustomMorsel;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;

    #[derive(Debug)]
    struct RangeMorsel {
        readiness_polls: AtomicUsize,
        shard: String,
        start: i64,
        len: usize,
    }

    impl CustomMorsel for RangeMorsel {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn io_state(&self) -> goose_vector::MorselIoState {
            if self.readiness_polls.fetch_add(1, Ordering::Relaxed) == 0 {
                goose_vector::MorselIoState::Pending(None)
            } else {
                goose_vector::MorselIoState::Ready
            }
        }

        fn estimated_rows(&self) -> usize {
            self.len
        }

        fn locality_key(&self) -> Option<&str> {
            Some(&self.shard)
        }

        fn locality_sub_id(&self) -> u64 {
            self.start as u64
        }
    }

    struct RangeCursor(std::sync::Mutex<std::vec::IntoIter<IoMorsel>>);

    impl goose_vector::MorselCursor for RangeCursor {
        fn estimated_splits(&self) -> usize {
            self.0.lock().unwrap().len()
        }

        fn next(
            &self,
            _driver: usize,
            _max_window_bytes: usize,
            _cancelled: &dyn Fn() -> bool,
        ) -> exn::Result<Option<(IoMorsel, usize)>, IoError> {
            Ok(self.0.lock().unwrap().next().map(|m| (m, 16)))
        }
    }

    struct SyntheticRangeSource {
        schema: Schema,
        total_rows: usize,
    }

    impl TableSource for SyntheticRangeSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn name(&self) -> &str {
            "synthetic"
        }

        fn schema(&self) -> &Schema {
            &self.schema
        }

        fn estimated_size_bytes(&self) -> Option<u64> {
            Some((self.total_rows * 16) as u64)
        }

        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            Some(goose_ir::stats::Estimate::Exact {
                value: self.total_rows as u64,
                source: goose_ir::stats::Provenance::Unspecified,
            })
        }

        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            let step = req.morsel_size.max(1);
            let mut morsels = Vec::new();
            let mut offset = 0usize;
            while offset < self.total_rows {
                let len = (self.total_rows - offset).min(step);
                morsels.push(IoMorsel::custom(RangeMorsel {
                    readiness_polls: AtomicUsize::new(0),
                    shard: format!("shard-{}", offset / step),
                    start: offset as i64,
                    len,
                }));
                offset += len;
            }
            Ok((
                morsels,
                ScanPlanStats {
                    total_files: 1,
                    total_row_groups: 1,
                    bytes_scanned: self.estimated_size_bytes().unwrap_or(0),
                    ..Default::default()
                },
            ))
        }

        fn plan_local_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(goose_vector::ScanMorsels, ScanPlanStats), IoError> {
            let (morsels, stats) = self.plan_morsels(req)?;
            let cursor = RangeCursor(std::sync::Mutex::new(morsels.into_iter()));
            Ok((goose_vector::ScanMorsels::Deferred(Box::new(cursor)), stats))
        }

        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            let Some(rm) = morsel.downcast_custom::<RangeMorsel>() else {
                exn::bail!(IoError::internal("Unexpected morsel type"));
            };
            assert!(rm.readiness_polls.load(Ordering::Relaxed) >= 2);
            assert_eq!(morsel.estimated_rows(), rm.len);
            assert_eq!(
                morsel.locality_key(),
                Some((rm.shard.as_str(), rm.start as u64))
            );
            let keys: Vec<ScalarValue> = (rm.start..rm.start + rm.len as i64)
                .map(|v| ScalarValue::Int64(v % 4))
                .collect();
            let vals: Vec<ScalarValue> = (rm.start..rm.start + rm.len as i64)
                .map(ScalarValue::Int64)
                .collect();
            let k_vec = Vector::from_scalars(&DataType::Int64, &keys).unwrap();
            let v_vec = Vector::from_scalars(&DataType::Int64, &vals).unwrap();
            let batch = RowVector::new(Arc::new(self.schema.clone()), vec![k_vec, v_vec]).unwrap();
            Ok(vec![batch])
        }

        fn encode_stage_source(&self, _filters: &[Expr]) -> exn::Result<Option<Vec<u8>>, IoError> {
            Ok(Some((self.total_rows as u64).to_le_bytes().to_vec()))
        }
    }

    struct SyntheticRangeStorage;
    impl goose_vector::SinkRuntime for SyntheticRangeStorage {
        fn new_run_id(&self) -> String {
            String::new()
        }
        fn staging_dir_for(&self, _target_path: &str, _run_id: &str) -> std::path::PathBuf {
            std::path::PathBuf::new()
        }
        fn validate_run_id(&self, _run_id: &str) -> exn::Result<(), IoError> {
            Ok(())
        }
        fn cleanup_staging_dir(&self, _staging_dir: &std::path::Path) {}
        fn open_driver_writer(
            &self,
            _spec: &goose_ir::SinkSpec,
            _input_schema: &Schema,
            _staging_dir: &std::path::Path,
            _worker_id: usize,
            _driver_id: usize,
        ) -> exn::Result<Box<dyn goose_vector::SinkDriverWriter>, IoError> {
            exn::bail!(IoError::internal("unsupported"))
        }
        fn commit_sink_local(
            &self,
            _spec: &goose_ir::SinkSpec,
            _input_schema: &Schema,
            _staged_outcomes: &[Vec<u8>],
        ) -> exn::Result<goose_vector::SinkCommitInfo, IoError> {
            exn::bail!(IoError::internal("unsupported"))
        }
        fn commit_sink_distributed(
            &self,
            _spec: &goose_ir::SinkSpec,
            _input_schema: &Schema,
            _staging_dir: &std::path::Path,
            _worker_outcomes: &[(usize, Vec<u8>)],
        ) -> exn::Result<goose_vector::SinkCommitInfo, IoError> {
            exn::bail!(IoError::internal("unsupported"))
        }
        fn encode_worker_outcomes(
            &self,
            _staged_outcomes: &[Vec<u8>],
        ) -> exn::Result<Vec<u8>, IoError> {
            exn::bail!(IoError::internal("unsupported"))
        }
    }
    impl goose_vector::WorkerStorageProvider for SyntheticRangeStorage {
        fn decode_stage_source(
            &self,
            _name: &str,
            schema: &Schema,
            payload: &[u8],
            _credentials: Vec<goose_vector::WireGrantEntry>,
            _replay_off_owner: bool,
        ) -> exn::Result<Arc<dyn TableSource>, IoError> {
            let bytes: [u8; 8] = payload
                .try_into()
                .map_err(|_| IoError::data_corruption("Invalid synthetic stage payload"))?;
            Ok(Arc::new(SyntheticRangeSource {
                schema: schema.clone(),
                total_rows: u64::from_le_bytes(bytes) as usize,
            }))
        }
        fn execute_compaction_task_json(&self, _task_json: &[u8]) -> exn::Result<Vec<u8>, IoError> {
            exn::bail!(IoError::internal("unsupported"))
        }
    }

    let schema = Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let src: Arc<dyn TableSource> = Arc::new(SyntheticRangeSource {
        schema: schema.clone(),
        total_rows: 400,
    });
    let mut cat = HashMap::new();
    cat.insert("synthetic".to_string(), src);

    let logical = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "synthetic",
                schema.clone(),
            ))),
            predicate: col("v").gte(lit(100_i64)),
        }),
        group_exprs: vec![col("grp")],
        grouping_sets: vec![],
        default_groups: vec![],
        aggr_exprs: vec![count(col("v")), sum(col("v"))],
        schema: Schema::new(vec![
            Field::new("grp", DataType::Int64, false),
            Field::new("cnt", DataType::Int64, false),
            Field::new("total", DataType::Int64, true),
        ]),
    };

    let logical = goose_ir::test_support::bind_test_plan(logical);

    let local_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(50);
    let phys_local = PhysicalPlanner::new(&local_cfg, &cat)
        .plan(&logical)
        .unwrap();
    let (local_batches, _) = Coordinator::execute(&phys_local, &local_cfg, &cat).unwrap();
    let mut local_rows: Vec<_> = local_batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
        .collect();
    local_rows.sort();
    assert_eq!(local_rows.len(), 4);
    assert_eq!(
        local_rows
            .iter()
            .map(|r| match r[1] {
                ScalarValue::Int64(c) => c,
                _ => panic!("expected Int64"),
            })
            .sum::<i64>(),
        300
    );

    let w_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(50);
    let storage: Arc<dyn goose_vector::WorkerStorageProvider> = Arc::new(SyntheticRangeStorage);
    let mut w1 =
        WorkerNode::start_with_storage("127.0.0.1:0", w_cfg.clone(), Arc::clone(&storage)).unwrap();
    let mut w2 = WorkerNode::start_with_storage("127.0.0.1:0", w_cfg, storage).unwrap();
    let dist_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(50)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: vec![w1.addr(), w2.addr()],
        });
    let phys_dist = PhysicalPlanner::new(&dist_cfg, &cat)
        .plan(&logical)
        .unwrap();
    let (dist_batches, _) = Coordinator::execute(&phys_dist, &dist_cfg, &cat).unwrap();
    let mut dist_rows: Vec<_> = dist_batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
        .collect();
    dist_rows.sort();
    assert_eq!(dist_rows, local_rows);
    w1.stop();
    w2.stop();
}

#[test]
fn spilled_inner_join_preserves_nulls_and_late_duplicates() {
    use goose_io::DiskSpillRuntime;
    use goose_io::ParquetTableSource;
    use goose_io::write_parquet_file;

    let dir = TestDir::new("spilled_membership");
    let probe = Schema::new(vec![Field::new("probe", DataType::Int64, true)]);
    let build = Schema::new(vec![Field::new("build", DataType::Int64, true)]);
    let null = ScalarValue::Null(DataType::Int64);
    let path = dir.join("probe.parquet");
    let batch = make_batch(
        &probe,
        vec![vec![
            0i64.into(),
            42i64.into(),
            (-1i64).into(),
            null.clone(),
        ]],
    );
    write_parquet_file(&path, &probe, &[batch], 16).unwrap();
    let source =
        Arc::new(ParquetTableSource::open("probe", vec![path]).unwrap()) as Arc<dyn TableSource>;
    let base: Vec<_> = (0..128i64)
        .map(|part| {
            let first = part * 2048;
            make_batch(
                &build,
                vec![(first..first + 2048).map(ScalarValue::Int64).collect()],
            )
        })
        .collect();
    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(512);
    let scan = |name: &str, schema: &Schema| {
        Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema.clone()),
        })
    };
    for (last, expected) in [(null.clone(), 2), (42i64.into(), 3)] {
        let mut batches = base.clone();
        batches.push(make_batch(&build, vec![vec![null.clone(), last]]));
        let catalog = HashMap::from([
            ("probe".into(), source.clone()),
            (
                "build".into(),
                Arc::new(MemoryTableSource::new("build", build.clone(), batches))
                    as Arc<dyn TableSource>,
            ),
        ]);
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: scan("probe", &probe),
            right: scan("build", &build),
            join_type: JoinType::Inner,
            on: vec![(col("probe"), col("build"))],
            filter: None,
            schema: probe.clone(),
            null_equals_null: vec![],
            output_projection: Some((vec![0], vec![])),
        };
        let pool = MemoryPool::new(1024 * 1024);
        let ctx = ExecutionContext::local(&cfg, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(Arc::new(DiskSpillRuntime::new(dir.path())));
        let (rows, profile) = execute_physical_plan(&join, &ctx).unwrap();
        assert_eq!(
            rows.iter().map(RowVector::active_rows).sum::<usize>(),
            expected
        );
        assert!(profile.spilled_bytes > 0);
        assert!(!has_elided_join(&profile));
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn ranked_unique_join_payload_is_recovered_for_the_winning_group() {
    use goose_ir::SortExpr;
    let _host = goose_ir::GlobalContext::isolated().build().enter();
    let key = |name| Field::new(name, DataType::Int64, false).with_id(goose_ir::next_column_id());
    let fs = Schema::new(vec![key("fk")]);
    let ds = Schema::new(vec![
        key("id"),
        Field::new("label", DataType::Utf8, true).with_id(goose_ir::next_column_id()),
    ]);
    let fk_col = goose_ir::col_ref(fs.field(0));
    let id_col = goose_ir::col_ref(ds.field(0));
    let label_col = goose_ir::col_ref(ds.field(1));
    let joined = fs.merge(&ds);
    let fact = PhysicalPlan::Values {
        schema: fs,
        rows: [1, 2, 2, 3, 8]
            .into_iter()
            .map(|n| vec![ScalarValue::Int64(n)])
            .collect(),
    };
    let build = PhysicalPlan::Values {
        schema: ds,
        rows: (1..=3)
            .map(|n| {
                vec![
                    ScalarValue::Int64(n),
                    ScalarValue::Utf8(format!("dimension {n}")),
                ]
            })
            .collect(),
    };
    let first = PhysicalPlan::HashJoin {
        left: Box::new(fact),
        right: Box::new(build),
        join_type: JoinType::Inner,
        on: vec![(fk_col.clone(), id_col.clone())],
        filter: None,
        null_equals_null: vec![],
        output_projection: None,
        build_side: Default::default(),
        schema: joined,
    };
    let ranked = |input: PhysicalPlan| {
        let in_schema = input.schema();
        let in_fk = in_schema.field(in_schema.index_of("fk").unwrap()).clone();
        let in_label = in_schema
            .field(in_schema.index_of("label").unwrap())
            .clone();
        let n_field = key("n");
        let n_col = goose_ir::col_ref(&n_field);
        PhysicalPlan::TopN {
            fetch: 1,
            exprs: vec![SortExpr::new(n_col, false, false)],
            input: Box::new(PhysicalPlan::HashAgg {
                grouping_plan: Default::default(),
                input: Box::new(input),
                mode: HashAggMode::Single,
                group_exprs: vec![goose_ir::col_ref(&in_fk), goose_ir::col_ref(&in_label)],
                aggr_exprs: vec![count_star()],
                default_key_positions: vec![],
                default_groups: vec![],
                schema: Schema::new(vec![in_fk, in_label, n_field]),
            }),
        }
    };
    let second = |ids: &[i64]| {
        let schema = first.schema();
        let rhs = Schema::new(vec![key("member")]);
        let join = PhysicalPlan::HashJoin {
            left: Box::new(first.clone()),
            right: Box::new(PhysicalPlan::Values {
                schema: rhs.clone(),
                rows: ids.iter().map(|&id| vec![ScalarValue::Int64(id)]).collect(),
            }),
            join_type: JoinType::Inner,
            on: vec![(id_col.clone(), goose_ir::col_ref(rhs.field(0)))],
            filter: None,
            null_equals_null: vec![],
            output_projection: None,
            build_side: Default::default(),
            schema: schema.merge(&rhs),
        };
        PhysicalPlan::Project {
            input: Box::new(join),
            exprs: vec![label_col.clone(), fk_col.clone()],
            schema: Schema::new(vec![schema.field(2).clone(), schema.field(0).clone()]),
        }
    };
    for (mut plan, ranked_groups, count) in [
        (ranked(first.clone()), true, 2),
        (ranked(second(&[1, 2])), true, 2),
        (ranked(second(&[1, 2, 2])), false, 4),
    ] {
        goose_exec::planner::grouping::prepare(&mut plan, &HashMap::new());
        let (rows, profile) = execute_physical_plan(
            &plan,
            &ExecutionContext::local(&ExecutionConfig::default(), &HashMap::new()),
        )
        .unwrap();
        assert_eq!(
            profile.format_tree().contains("ranked rows=1"),
            ranked_groups,
            "{}",
            profile.format_tree()
        );
        assert_eq!(
            rows[0].get_row(0),
            vec![
                ScalarValue::Int64(2),
                ScalarValue::Utf8("dimension 2".into()),
                ScalarValue::Int64(count)
            ]
        );
    }
}

#[test]
fn deferred_rank_preserves_qualified_columns_with_the_same_name() {
    use goose_ir::SortExpr;
    use goose_ir::col_ref;
    use goose_ir::next_column_id;
    let _host = goose_ir::GlobalContext::isolated().build().enter();
    let key = |name| Field::new(name, DataType::Int64, false).with_id(next_column_id());
    let metric = |qualifier| key("metric").with_qualifier(qualifier);
    let fk = key("fk");
    let f_metric = metric("f");
    let id = key("id");
    let d_metric = metric("d");
    let label = Field::new("label", DataType::Utf8, false).with_id(next_column_id());
    let a_metric = metric("a");
    let fs = Schema::new(vec![fk.clone(), f_metric]);
    let ds = Schema::new(vec![id.clone(), d_metric.clone(), label.clone()]);
    let joined = fs.merge(&ds);
    let fact = PhysicalPlan::Values {
        schema: fs,
        rows: [1, 1, 1, 2]
            .map(|k| vec![ScalarValue::Int64(k), ScalarValue::Int64(0)])
            .into(),
    };
    let dim = PhysicalPlan::Values {
        schema: ds,
        rows: [(1, 4, "one"), (2, 9, "two")]
            .into_iter()
            .map(|(k, v, label)| {
                vec![
                    ScalarValue::Int64(k),
                    ScalarValue::Int64(v),
                    ScalarValue::Utf8(label.into()),
                ]
            })
            .collect(),
    };
    let mut ranked = PhysicalPlan::TopN {
        fetch: 1,
        exprs: vec![SortExpr::new(col_ref(&a_metric), false, false)],
        input: Box::new(PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::HashJoin {
                left: Box::new(fact),
                right: Box::new(dim),
                join_type: JoinType::Inner,
                on: vec![(col_ref(&fk), col_ref(&id))],
                null_equals_null: vec![],
                filter: None,
                output_projection: None,
                build_side: Default::default(),
                schema: joined,
            }),
            mode: HashAggMode::Single,
            group_exprs: vec![col_ref(&fk), col_ref(&d_metric), col_ref(&label)],
            aggr_exprs: vec![sum(col_ref(&d_metric))],
            default_key_positions: vec![],
            default_groups: vec![],
            schema: Schema::new(vec![fk, d_metric, label, a_metric]),
        }),
    };
    goose_exec::planner::grouping::prepare(&mut ranked, &HashMap::new());
    let (rows, profile) = execute_physical_plan(
        &ranked,
        &ExecutionContext::local(&ExecutionConfig::default(), &HashMap::new()),
    )
    .unwrap();
    assert!(
        profile.format_tree().contains("ranked rows=1"),
        "{}",
        profile.format_tree()
    );
    assert_eq!(
        rows[0].get_row(0),
        vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(4),
            ScalarValue::Utf8("one".into()),
            ScalarValue::Int64(12)
        ]
    );
}
