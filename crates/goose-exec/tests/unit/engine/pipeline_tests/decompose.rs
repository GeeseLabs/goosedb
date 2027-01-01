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

//! Grouped membership filters through enclosing lookups.

use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::engine::ExecutionContext;
use crate::engine::execute_node;
use crate::planner::PhysicalPlan;
use crate::planner::guards::enclosing_join_may_filter;

#[test]
fn nested_grouped_membership_allows_unfiltered_enclosing_lookup_and_guards_selective() {
    use goose_io::MemoryTableSource;
    use goose_ir::BinaryOp;
    use goose_ir::TableScanSpec;
    use goose_ir::col;

    use crate::engine::HashMap;
    use crate::planner::BuildSide;
    use crate::planner::LeftBuild;

    let fact_schema = Arc::new(Schema::new(vec![Field::new(
        "f_ck",
        DataType::Int64,
        false,
    )]));
    let cust_schema = Arc::new(Schema::new(vec![
        Field::new("c_ck", DataType::Int64, false),
        Field::new("c_nk", DataType::Int64, false),
    ]));
    let nat_schema = Arc::new(Schema::new(vec![
        Field::new("n_nk", DataType::Int64, false),
        Field::new("n_tag", DataType::Int64, false),
    ]));

    // 100 matching customers out of 2,000 total so the grouped-probe membership
    // ratio (100 <= 2000 / 2) triggers filtering when admitted.
    let fact_batch = RowVector::new(
        fact_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..100i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let cust_batch = RowVector::new(
        cust_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..2000i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..2000i64)
                    .map(|i| ScalarValue::Int64(i % 5))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let nat_batch = RowVector::new(
        nat_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..5i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(10..15i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let empty_nat_batch = RowVector::new(
        nat_schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int64, &[]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[]).unwrap(),
        ],
    )
    .unwrap();

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "fact".to_string(),
        Arc::new(MemoryTableSource::new(
            "fact",
            (*fact_schema).clone(),
            vec![fact_batch],
        )),
    );
    catalog.insert(
        "cust".to_string(),
        Arc::new(MemoryTableSource::new(
            "cust",
            (*cust_schema).clone(),
            vec![cust_batch],
        )),
    );
    catalog.insert(
        "nat".to_string(),
        Arc::new(MemoryTableSource::new(
            "nat",
            (*nat_schema).clone(),
            vec![nat_batch],
        )),
    );
    catalog.insert(
        "empty_nat".to_string(),
        Arc::new(MemoryTableSource::new(
            "empty_nat",
            (*nat_schema).clone(),
            vec![empty_nat_batch],
        )),
    );

    let inner_schema = Schema::new(vec![
        Field::new("f_ck", DataType::Int64, false),
        Field::new("c_ck", DataType::Int64, false),
        Field::new("c_nk", DataType::Int64, false),
    ]);
    let outer_schema = Schema::new(vec![
        Field::new("f_ck", DataType::Int64, false),
        Field::new("c_ck", DataType::Int64, false),
        Field::new("c_nk", DataType::Int64, false),
        Field::new("n_nk", DataType::Int64, false),
        Field::new("n_tag", DataType::Int64, false),
    ]);

    let make_plan = |nat_plan: PhysicalPlan, outer_filter: Option<Expr>| {
        let inner = PhysicalPlan::HashJoin {
            build_side: BuildSide::Left(LeftBuild::Membership {
                keys: vec![(0, "c_ck".to_string())],
                base: 2000,
                replay_bytes: 1024,
            }),
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("fact", (*fact_schema).clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("cust", (*cust_schema).clone()),
            }),
            join_type: JoinType::Inner,
            on: vec![(col("f_ck"), col("c_ck"))],
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: None,
            schema: inner_schema.clone(),
        };
        PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(inner),
            right: Box::new(nat_plan),
            join_type: JoinType::Inner,
            on: vec![(col("c_nk"), col("n_nk"))],
            filter: outer_filter,
            null_equals_null: Vec::new(),
            output_projection: None,
            schema: outer_schema.clone(),
        }
    };

    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let ctx = ExecutionContext::local(&cfg, &catalog);

    // 1. Plain unfiltered dimension lookup above eager grouped-probe join:
    // membership filter is admitted and filters the inner build scan.
    let plan_unfiltered = make_plan(
        PhysicalPlan::Scan {
            spec: TableScanSpec::new("nat", (*nat_schema).clone()),
        },
        None,
    );
    let (out, prof) = execute_node(&plan_unfiltered, &ctx, &mut None).unwrap();
    assert_eq!(out.iter().map(RowVector::active_rows).sum::<usize>(), 100);
    let prof_text = format!("{prof:?}");
    assert!(
        prof_text.contains("build scan filtered=true"),
        "unfiltered enclosing lookup should admit inner membership filter: {prof_text}"
    );

    // 2. Empty unfiltered lookup table still produces exact 0-row result.
    let plan_empty = make_plan(
        PhysicalPlan::Scan {
            spec: TableScanSpec::new("empty_nat", (*nat_schema).clone()),
        },
        None,
    );
    let (out_empty, _) = execute_node(&plan_empty, &ctx, &mut None).unwrap();
    assert_eq!(
        out_empty.iter().map(RowVector::active_rows).sum::<usize>(),
        0
    );

    // 3. Selective enclosing join (Filter over right scan, or scan with pushed
    // filters/limit) keeps nested_grouped=true so its selective filter stays
    // on the ordinary pipeline.
    let pred_nk0 = Expr::BinaryExpr {
        left: Box::new(col("n_nk")),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let plan_filtered = make_plan(
        PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("nat", (*nat_schema).clone()),
            }),
            predicate: pred_nk0.clone(),
        },
        None,
    );
    let (out_filtered, prof_filtered) = execute_node(&plan_filtered, &ctx, &mut None).unwrap();
    assert_eq!(
        out_filtered
            .iter()
            .map(RowVector::active_rows)
            .sum::<usize>(),
        20
    );
    let prof_filtered_text = format!("{prof_filtered:?}");
    assert!(
        !prof_filtered_text.contains("build scan filtered="),
        "filtered enclosing join must keep nested_grouped guard: {prof_filtered_text}"
    );

    let mut scan_with_filter = TableScanSpec::new("nat", (*nat_schema).clone());
    scan_with_filter.filters.push(pred_nk0);
    assert!(enclosing_join_may_filter(&make_plan(
        PhysicalPlan::Scan {
            spec: scan_with_filter,
        },
        None
    )));
    let mut scan_with_limit = TableScanSpec::new("nat", (*nat_schema).clone());
    scan_with_limit.limit = Some(1);
    assert!(enclosing_join_may_filter(&make_plan(
        PhysicalPlan::Scan {
            spec: scan_with_limit,
        },
        None
    )));

    // 4. Enclosing join with non-equi filter also keeps nested_grouped=true.
    let plan_join_filter = make_plan(
        PhysicalPlan::Scan {
            spec: TableScanSpec::new("nat", (*nat_schema).clone()),
        },
        Some(Expr::BinaryExpr {
            left: Box::new(col("n_tag")),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int64(10))),
            data_type: DataType::Boolean,
        }),
    );
    let (out_jf, prof_jf) = execute_node(&plan_join_filter, &ctx, &mut None).unwrap();
    assert_eq!(out_jf.iter().map(RowVector::active_rows).sum::<usize>(), 20);
    let prof_jf_text = format!("{prof_jf:?}");
    assert!(
        !prof_jf_text.contains("build scan filtered="),
        "enclosing join with filter must keep nested_grouped guard: {prof_jf_text}"
    );
}

#[test]
fn preceding_build_key_fires_with_spill_runtime_and_retains_one_shot_producer_on_grace_spill() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_exec::memory_pool::MemoryPool;
    use goose_io::MemoryTableSource;
    use goose_io::spill::DiskSpillRuntime;
    use goose_ir::BinaryOp;
    use goose_ir::TableScanSpec;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::ScanPlanStats;
    use goose_vector::SpillRuntime;
    use goose_vector::TableSource;

    use crate::engine::HashMap;

    struct CountingOneShotSource {
        inner: MemoryTableSource,
        scans: Arc<AtomicUsize>,
        max_scans: usize,
    }

    impl TableSource for CountingOneShotSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            self.inner.estimated_row_count()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            let n = self.scans.fetch_add(1, Ordering::SeqCst) + 1;
            assert!(
                n <= self.max_scans,
                "one-shot producer scanned {n} times (limit {})",
                self.max_scans
            );
            self.inner.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            self.inner.read_morsel(morsel, batch_size)
        }
    }

    // Fact (lineitem) -> big_dim (orders, 20K rows with wide pad) -> small_dim (customer, 1K rows
    // filtered to 100).
    let fact_schema =
        Arc::new(Schema::new(vec![Field::new("f_ok", DataType::Int64, false)]).with_global_ids());
    let orders_schema = Arc::new(
        Schema::new(vec![
            Field::new("o_ok", DataType::Int64, false),
            Field::new("o_ck", DataType::Int64, false),
            Field::new("o_pad", DataType::Utf8, false),
        ])
        .with_global_ids(),
    );
    let cust_schema = Arc::new(
        Schema::new(vec![
            Field::new("c_ck", DataType::Int64, false),
            Field::new("c_tag", DataType::Int64, false),
        ])
        .with_global_ids(),
    );

    let fact_rows = 2_000i64;
    let orders_rows = 20_000i64;
    let cust_rows = 1_000i64;
    let pad = "p".repeat(160);

    let fact_batch = RowVector::new(
        fact_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..fact_rows).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let orders_batches: Vec<RowVector> = (0..orders_rows)
        .step_by(500)
        .map(|start| {
            let end = (start + 500).min(orders_rows);
            RowVector::new(
                orders_schema.clone(),
                vec![
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(start..end).map(ScalarValue::Int64).collect::<Vec<_>>(),
                    )
                    .unwrap(),
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(start..end)
                            .map(|i| ScalarValue::Int64(i % cust_rows))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &(start..end)
                            .map(|i| ScalarValue::Utf8(format!("{pad}{i}")))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ],
            )
            .unwrap()
        })
        .collect();
    let cust_batch = RowVector::new(
        cust_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..cust_rows).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..cust_rows)
                    .map(|i| ScalarValue::Int64(i % 10))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let join1_schema = fact_schema.merge(&orders_schema);
    let join2_schema = join1_schema.merge(&cust_schema);

    let cust_filter = Expr::BinaryExpr {
        left: Box::new(goose_ir::col_ref(cust_schema.field(1))),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let mut cust_spec = TableScanSpec::new("cust", (*cust_schema).clone());
    cust_spec.filters.push(cust_filter.clone());

    let plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("fact", (*fact_schema).clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("orders", (*orders_schema).clone()),
            }),
            join_type: JoinType::Inner,
            on: vec![(
                goose_ir::col_ref(fact_schema.field(0)),
                goose_ir::col_ref(orders_schema.field(0)),
            )],
            null_equals_null: vec![false],
            filter: None,
            schema: join1_schema,
            output_projection: None,
        }),
        right: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan { spec: cust_spec }),
            predicate: cust_filter,
        }),
        join_type: JoinType::Inner,
        on: vec![(
            goose_ir::col_ref(orders_schema.field(1)),
            goose_ir::col_ref(cust_schema.field(0)),
        )],
        null_equals_null: vec![false],
        filter: None,
        schema: join2_schema,
        output_projection: None,
    };

    // Case A: Spill runtime configured with roomy pool (32 MiB) -> preceding_build_key MUST fire
    // and prune orders from 20,000 down to ~2,000 rows while scanning cust once.
    // Case B: Tight memory pool (512 KiB) forcing orders into Grace spill while cust fits in
    // limit_bytes / 8 -> cust MUST be retained (scanned exactly once, never rebuilt) and match.
    for (label, limit_bytes) in [
        ("roomy", 32 * 1024 * 1024usize),
        ("tight_grace", 512 * 1024),
    ] {
        let scans = Arc::new(AtomicUsize::new(0));
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "fact".to_string(),
            Arc::new(MemoryTableSource::new(
                "fact",
                (*fact_schema).clone(),
                vec![fact_batch.clone()],
            )),
        );
        catalog.insert(
            "orders".to_string(),
            Arc::new(MemoryTableSource::new(
                "orders",
                (*orders_schema).clone(),
                orders_batches.clone(),
            )),
        );
        catalog.insert(
            "cust".to_string(),
            Arc::new(CountingOneShotSource {
                inner: MemoryTableSource::new(
                    "cust",
                    (*cust_schema).clone(),
                    vec![cust_batch.clone()],
                ),
                scans: Arc::clone(&scans),
                max_scans: 1,
            }),
        );

        let dir =
            std::env::temp_dir().join(format!("goose-preceding-rf-{label}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.clone()));
        let pool = Arc::new(MemoryPool::new(limit_bytes));
        let config = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(256)
            .with_morsel_size(500)
            .with_memory_limit_bytes(Some(limit_bytes));
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(Arc::clone(&pool))
            .with_spill_runtime(spill);

        let (out, profile) = execute_node(&plan, &ctx, &mut None).unwrap();
        let rows: usize = out.iter().map(RowVector::active_rows).sum();
        assert_eq!(rows, 200, "{label}: expected 200 matching rows");
        assert_eq!(
            scans.load(Ordering::SeqCst),
            1,
            "{label}: one-shot producer must be scanned exactly once"
        );
        let tree = format!("{profile:?}");
        assert!(
            tree.contains("runtime filters: o_ck"),
            "{label}: expected preceding_build_key RF on orders scan:\n{tree}"
        );
        drop(out);
        assert_eq!(pool.reserved_bytes(), 0, "{label}: pool must drain to zero");
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn grace_spill_propagates_preceding_rf_retention_across_multi_hop_join_chain() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_exec::memory_pool::MemoryPool;
    use goose_io::MemoryTableSource;
    use goose_io::spill::DiskSpillRuntime;
    use goose_ir::BinaryOp;
    use goose_ir::TableScanSpec;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::ScanPlanStats;
    use goose_vector::SpillRuntime;
    use goose_vector::TableSource;

    use crate::engine::HashMap;

    struct OneShotSource {
        inner: MemoryTableSource,
        scans: Arc<AtomicUsize>,
    }

    impl TableSource for OneShotSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            self.inner.estimated_row_count()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            let n = self.scans.fetch_add(1, Ordering::SeqCst) + 1;
            assert_eq!(n, 1, "one-shot J2 producer must never be scanned twice");
            self.inner.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            self.inner.read_morsel(morsel, batch_size)
        }
    }

    // 3-join spine: ((fact ⋈ J0_big_spills) ⋈ J1_retained_small) ⋈ J2_one_shot
    // - J0 (rev_idx=0): wide 12K-row table -> spills into Grace under 1 MiB pool.
    // - J1 (rev_idx=1): 2K-row table whose build is pruned by J2's preceding_build_key RF,
    //   producing a selective RF onto fact so J1 is retained in tail_joins[0].
    // - J2 (rev_idx=2): 200-row filtered one-shot table (filters.is_empty() on fact because its key
    //   comes from J1, not fact) -> MUST be retained via multi-hop propagation!
    let fact_schema = Arc::new(
        Schema::new(vec![
            Field::new("f_k0", DataType::Int64, false),
            Field::new("f_k1", DataType::Int64, false),
        ])
        .with_global_ids(),
    );
    let j0_schema = Arc::new(
        Schema::new(vec![
            Field::new("b0_k", DataType::Int64, false),
            Field::new("b0_pad", DataType::Utf8, false),
        ])
        .with_global_ids(),
    );
    let j1_schema = Arc::new(
        Schema::new(vec![
            Field::new("b1_k", DataType::Int64, false),
            Field::new("b1_k2", DataType::Int64, false),
        ])
        .with_global_ids(),
    );
    let j2_schema = Arc::new(
        Schema::new(vec![
            Field::new("b2_k", DataType::Int64, false),
            Field::new("b2_tag", DataType::Int64, false),
        ])
        .with_global_ids(),
    );

    let fact_batch = RowVector::new(
        fact_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..2_000i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..2_000i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let pad = "x".repeat(220);
    let j0_batches: Vec<RowVector> = (0..12_000i64)
        .step_by(500)
        .map(|start| {
            let end = (start + 500).min(12_000);
            RowVector::new(
                j0_schema.clone(),
                vec![
                    Vector::from_scalars(
                        &DataType::Int64,
                        &(start..end).map(ScalarValue::Int64).collect::<Vec<_>>(),
                    )
                    .unwrap(),
                    Vector::from_scalars(
                        &DataType::Utf8,
                        &(start..end)
                            .map(|i| ScalarValue::Utf8(format!("{pad}{i}")))
                            .collect::<Vec<_>>(),
                    )
                    .unwrap(),
                ],
            )
            .unwrap()
        })
        .collect();
    let j1_batch = RowVector::new(
        j1_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..2_000i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..2_000i64)
                    .map(|i| ScalarValue::Int64(i % 200))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let j2_batch = RowVector::new(
        j2_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..200i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..200i64)
                    .map(|i| ScalarValue::Int64(i % 10))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let s0 = fact_schema.merge(&j0_schema);
    let s1 = s0.merge(&j1_schema);
    let s2 = s1.merge(&j2_schema);
    let j1_filter = Expr::BinaryExpr {
        left: Box::new(goose_ir::col_ref(j1_schema.field(0))),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(1_000))),
        data_type: DataType::Boolean,
    };
    let mut j1_spec = TableScanSpec::new("j1", (*j1_schema).clone());
    j1_spec.filters.push(j1_filter.clone());
    let j2_filter = Expr::BinaryExpr {
        left: Box::new(goose_ir::col_ref(j2_schema.field(1))),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let mut j2_spec = TableScanSpec::new("j2", (*j2_schema).clone());
    j2_spec.filters.push(j2_filter.clone());

    let plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("fact", (*fact_schema).clone()),
                }),
                right: Box::new(PhysicalPlan::Scan {
                    spec: TableScanSpec::new("j0", (*j0_schema).clone()),
                }),
                join_type: JoinType::Inner,
                on: vec![(
                    goose_ir::col_ref(fact_schema.field(0)),
                    goose_ir::col_ref(j0_schema.field(0)),
                )],
                null_equals_null: vec![false],
                filter: None,
                schema: s0,
                output_projection: None,
            }),
            right: Box::new(PhysicalPlan::Scan { spec: j1_spec }),
            join_type: JoinType::Inner,
            on: vec![(
                goose_ir::col_ref(fact_schema.field(1)),
                goose_ir::col_ref(j1_schema.field(0)),
            )],
            null_equals_null: vec![false],
            filter: None,
            schema: s1,
            output_projection: None,
        }),
        right: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan { spec: j2_spec }),
            predicate: j2_filter,
        }),
        join_type: JoinType::Inner,
        on: vec![(
            goose_ir::col_ref(j1_schema.field(1)),
            goose_ir::col_ref(j2_schema.field(0)),
        )],
        null_equals_null: vec![false],
        filter: None,
        schema: s2,
        output_projection: None,
    };

    let scans = Arc::new(AtomicUsize::new(0));
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "fact".into(),
        Arc::new(MemoryTableSource::new(
            "fact",
            (*fact_schema).clone(),
            vec![fact_batch],
        )),
    );
    catalog.insert(
        "j0".into(),
        Arc::new(MemoryTableSource::new(
            "j0",
            (*j0_schema).clone(),
            j0_batches,
        )),
    );
    catalog.insert(
        "j1".into(),
        Arc::new(MemoryTableSource::new(
            "j1",
            (*j1_schema).clone(),
            vec![j1_batch],
        )),
    );
    catalog.insert(
        "j2".into(),
        Arc::new(OneShotSource {
            inner: MemoryTableSource::new("j2", (*j2_schema).clone(), vec![j2_batch]),
            scans: Arc::clone(&scans),
        }),
    );

    let limit_bytes = 1024 * 1024usize;
    let dir = std::env::temp_dir().join(format!("goose-multihop-rf-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let spill: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.clone()));
    let pool = Arc::new(MemoryPool::new(limit_bytes));
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(256)
        .with_morsel_size(500)
        .with_memory_limit_bytes(Some(limit_bytes));
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(spill);

    let (out, profile) = execute_node(&plan, &ctx, &mut None).unwrap();
    let rows: usize = out.iter().map(RowVector::active_rows).sum();
    assert_eq!(rows, 200);
    assert_eq!(scans.load(Ordering::SeqCst), 1);
    let tree = format!("{profile:?}");
    assert!(
        tree.contains("runtime filters: b1_k2"),
        "expected J2 preceding RF on J1 scan:\n{tree}"
    );
    drop(out);
    assert_eq!(pool.reserved_bytes(), 0);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A preserved semi-join side publishes membership on a key that an inner join
/// receives from its build input. The filter crosses to the equal probe key and
/// reaches both the grouped probe's scan and the sibling build scan.
#[test]
fn preserved_membership_crosses_flipped_inner_join_into_grouped_probe() {
    use goose_io::MemoryTableSource;
    use goose_ir::TableScanSpec;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::RuntimeFilter;
    use goose_vector::ScanPlanStats;
    use goose_vector::SelectivityVector;
    use parking_lot::Mutex;

    use crate::engine::HashMap;
    use crate::operators::hash_agg::HashAggMode;
    use crate::planner::BuildSide;
    use crate::planner::LeftBuild;

    // Records every runtime filter offered to the scan.
    struct Recording {
        inner: MemoryTableSource,
        seen: Arc<Mutex<Vec<RuntimeFilter>>>,
    }

    impl TableSource for Recording {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
            self.inner.estimated_row_count()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn row_count_upper_bound(&self) -> Option<u64> {
            self.inner.row_count_upper_bound()
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            self.seen.lock().extend_from_slice(req.runtime_filters);
            self.inner.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            self.inner.read_morsel(morsel, batch_size)
        }
    }

    let int64 = |values: &mut dyn Iterator<Item = i64>| {
        Vector::from_scalars(
            &DataType::Int64,
            &values.map(ScalarValue::Int64).collect::<Vec<_>>(),
        )
        .unwrap()
    };
    let qty = DataType::Decimal(15, 2);
    let field = |name: &str, ty: &DataType| {
        Field::new(name, ty.clone(), false).with_id(goose_ir::next_column_id())
    };

    // 1,000 suppliers in 25 nations; nation 3 keeps 40 (4%).
    let supplier = Schema::new(vec![
        field("s_suppkey", &DataType::Int64),
        field("s_nationkey", &DataType::Int64),
    ]);
    let supplier_rows = RowVector::new(
        Arc::new(supplier.clone()),
        vec![
            int64(&mut (0..1_000)),
            int64(&mut (0..1_000).map(|s| s % 25)),
        ],
    )
    .unwrap();
    // 20,000 line items over 500 parts, two suppliers per part.
    let line = |i: i64| (i % 500, (i * 7) % 1_000, (i % 50 + 1) * 100);
    let lineitem = Schema::new(vec![
        field("l_partkey", &DataType::Int64),
        field("l_suppkey", &DataType::Int64),
        field("l_quantity", &qty),
    ]);
    let lineitem_rows = RowVector::new(
        Arc::new(lineitem.clone()),
        vec![
            int64(&mut (0..20_000).map(|i| line(i).0)),
            int64(&mut (0..20_000).map(|i| line(i).1)),
            Vector::from_scalars(
                &qty,
                &(0..20_000)
                    .map(|i| ScalarValue::Decimal128(i128::from(line(i).2), 15, 2))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    // Four suppliers per part; half of the parts qualify.
    let stock = |n: i64| (n / 4, (7 * (n / 4) + 250 * (n % 4)) % 1_000, (n * 37) % 600);
    let partsupp = Schema::new(vec![
        field("ps_partkey", &DataType::Int64),
        field("ps_suppkey", &DataType::Int64),
        field("ps_availqty", &DataType::Int32),
    ]);
    let partsupp_rows = RowVector::new(
        Arc::new(partsupp.clone()),
        vec![
            int64(&mut (0..2_000).map(|n| stock(n).0)),
            int64(&mut (0..2_000).map(|n| stock(n).1)),
            Vector::from_scalars(
                &DataType::Int32,
                &(0..2_000)
                    .map(|n| ScalarValue::Int32(stock(n).2 as i32))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let part = Schema::new(vec![
        field("p_partkey", &DataType::Int64),
        field("p_flag", &DataType::Int64),
    ]);
    let part_rows = RowVector::new(
        Arc::new(part.clone()),
        vec![int64(&mut (0..500)), int64(&mut (0..500).map(|p| p % 2))],
    )
    .unwrap();

    let mut seen = HashMap::new();
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    for (name, schema, rows) in [
        ("supplier", &supplier, supplier_rows),
        ("lineitem", &lineitem, lineitem_rows),
        ("partsupp", &partsupp, partsupp_rows),
        ("part", &part, part_rows),
    ] {
        let log = Arc::new(Mutex::new(Vec::new()));
        seen.insert(name, Arc::clone(&log));
        catalog.insert(
            name.to_string(),
            Arc::new(Recording {
                inner: MemoryTableSource::new(name, schema.clone(), vec![rows]),
                seen: log,
            }),
        );
    }
    let scan = |name: &str, schema: &Schema| {
        Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new(name, schema.clone()),
        })
    };
    let eq = |schema: &Schema, idx: usize, r: i64| {
        goose_ir::col_ref(schema.field(idx)).eq(Expr::Literal(ScalarValue::Int64(r)))
    };

    // Grouped probe: SUM(l_quantity) per (part, supplier), scaled by one half.
    let sum_ty = DataType::Decimal(38, 2);
    let grouped = Schema::new(vec![
        field("g_partkey", &DataType::Int64),
        field("g_suppkey", &DataType::Int64),
        Field::new("sum_qty", sum_ty.clone(), true).with_id(goose_ir::next_column_id()),
    ]);
    let half =
        goose_ir::col_ref(grouped.field(2)) * Expr::Literal(ScalarValue::Decimal128(5, 1, 1));
    let half_ty = half.data_type(&grouped).unwrap();
    let scaled = Schema::new(vec![
        field("p_partkey", &DataType::Int64),
        field("p_suppkey", &DataType::Int64),
        Field::new("half_qty", half_ty.clone(), true).with_id(goose_ir::next_column_id()),
    ]);
    let renamed = Schema::new(vec![
        field("sq6", &DataType::Int64),
        field("sq7", &DataType::Int64),
        Field::new("half_qty", half_ty, true).with_id(goose_ir::next_column_id()),
    ]);
    let probe = PhysicalPlan::Project {
        exprs: vec![
            goose_ir::col_ref(scaled.field(0)),
            goose_ir::col_ref(scaled.field(1)),
            goose_ir::col_ref(scaled.field(2)),
        ],
        schema: renamed.clone(),
        input: Box::new(PhysicalPlan::Project {
            exprs: vec![
                goose_ir::col_ref(grouped.field(0)),
                goose_ir::col_ref(grouped.field(1)),
                half,
            ],
            schema: scaled,
            input: Box::new(PhysicalPlan::HashAgg {
                grouping_plan: Default::default(),
                input: scan("lineitem", &lineitem),
                mode: HashAggMode::Single,
                group_exprs: vec![
                    goose_ir::col_ref(lineitem.field(0)),
                    goose_ir::col_ref(lineitem.field(1)),
                ],
                aggr_exprs: vec![goose_ir::sum(goose_ir::col_ref(lineitem.field(2)))],
                schema: grouped,
                default_key_positions: vec![],
                default_groups: vec![],
            }),
        }),
    };
    // Build: partsupp restricted to qualifying parts.
    let stocked = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: scan("partsupp", &partsupp),
        right: Box::new(PhysicalPlan::Filter {
            input: scan("part", &part),
            predicate: eq(&part, 1, 0),
        }),
        join_type: JoinType::LeftSemi,
        on: vec![(
            goose_ir::col_ref(partsupp.field(0)),
            goose_ir::col_ref(part.field(0)),
        )],
        filter: None,
        null_equals_null: vec![false],
        output_projection: None,
        schema: partsupp.clone(),
    };
    let mut joined = renamed.fields.clone();
    joined.extend(partsupp.fields.iter().cloned());
    let sq9_schema = Schema::new(vec![field("sq9", &DataType::Int64)]);
    let excess = PhysicalPlan::Project {
        exprs: vec![goose_ir::col_ref(partsupp.field(1))],
        schema: sq9_schema.clone(),
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(probe),
            right: Box::new(stocked),
            join_type: JoinType::Inner,
            on: vec![
                (
                    goose_ir::col_ref(renamed.field(0)),
                    goose_ir::col_ref(partsupp.field(0)),
                ),
                (
                    goose_ir::col_ref(renamed.field(1)),
                    goose_ir::col_ref(partsupp.field(1)),
                ),
            ],
            filter: Some(
                goose_ir::col_ref(partsupp.field(2)).gt(goose_ir::col_ref(renamed.field(2))),
            ),
            null_equals_null: vec![false, false],
            output_projection: None,
            schema: Schema::new(joined.into_vec()),
        }),
    };
    let mut plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Filter {
            input: scan("supplier", &supplier),
            predicate: eq(&supplier, 1, 3),
        }),
        right: Box::new(excess),
        join_type: JoinType::LeftSemi,
        on: vec![(
            goose_ir::col_ref(supplier.field(0)),
            goose_ir::col_ref(sq9_schema.field(0)),
        )],
        filter: None,
        null_equals_null: vec![false],
        output_projection: None,
        schema: supplier.clone(),
    };
    let ordinary = plan.clone();
    crate::planner::build_side::prepare(&mut plan, &catalog);
    let PhysicalPlan::HashJoin {
        build_side: BuildSide::Left(LeftBuild::Membership { keys, .. }),
        ..
    } = &plan
    else {
        panic!("preserved side was not selected: {}", plan.display_tree())
    };
    assert_eq!(keys.as_slice(), [(0, "g_suppkey".to_string())]);

    let config = ExecutionConfig::default().with_num_drivers(2);
    let ctx = ExecutionContext::local(&config, &catalog);
    let run = |plan: &PhysicalPlan| {
        for log in seen.values() {
            log.lock().clear();
        }
        let (out, _) = execute_node(plan, &ctx, &mut None).unwrap();
        let mut keys: Vec<i64> = out
            .iter()
            .map(RowVector::compact)
            .flat_map(|b| (0..b.num_rows).map(move |r| b.get_row(r)))
            .map(|row| match row[0] {
                ScalarValue::Int64(key) => key,
                ref other => panic!("unexpected key {other:?}"),
            })
            .collect();
        keys.sort_unstable();
        keys
    };

    // Independent oracle over the generated rows.
    let mut sums = HashMap::new();
    for i in 0..20_000 {
        let (p, s, cents) = line(i);
        *sums.entry((p, s)).or_insert(0) += cents;
    }
    let mut expected: Vec<i64> = (0..2_000)
        .map(stock)
        .filter(|&(p, s, avail)| {
            p % 2 == 0 && sums.get(&(p, s)).is_some_and(|&cents| avail * 200 > cents)
        })
        .map(|(_, s, _)| s)
        .filter(|s| s % 25 == 3)
        .collect();
    expected.sort_unstable();
    expected.dedup();
    assert!(!expected.is_empty() && expected.len() < 40);

    assert_eq!(run(&plan), expected);
    // Both scans receive the preserved suppliers, not the full key domain.
    let members = Vector::from_scalars(
        &DataType::Int64,
        &[3, 28, 0, 1, 500, 999].map(ScalarValue::Int64),
    )
    .unwrap();
    for (table, column) in [("lineitem", "l_suppkey"), ("partsupp", "ps_suppkey")] {
        let log = seen[table].lock();
        assert!(
            log.iter().any(|rf| {
                let kept: SelectivityVector = rf.eval_on_vector(&members, None);
                rf.column_name == column
                    && (0..6)
                        .map(|i| kept.is_selected(i))
                        .eq([true, true, false, false, false, false])
            }),
            "{table} lacks the preserved {column} filter: {:?}",
            log.iter().map(|rf| &rf.column_name).collect::<Vec<_>>()
        );
    }
    assert_eq!(run(&ordinary), expected);
}

/// An exchange yields its rows once. Whichever build in a join chain spills, the
/// builds above and below it must be probed as they are, not read again.
#[test]
fn grace_spill_never_reopens_the_exchanges_of_adjacent_builds() {
    use std::collections::VecDeque;

    use goose_exec::error::ExecError;
    use goose_exec::memory_pool::MemoryPool;
    use goose_io::spill::DiskSpillRuntime;
    use goose_ir::col;
    use parking_lot::Mutex;

    use crate::engine::ExchangeBatchStream;
    use crate::engine::HashMap;

    struct Drain(Mutex<VecDeque<RowVector>>);
    impl ExchangeBatchStream for Drain {
        fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
            Ok(self.0.lock().pop_front())
        }
    }

    const PROBE_ROWS: i64 = 3_000;
    let schema = |id: u64| {
        Schema::new(vec![
            Field::new(format!("k{id}"), DataType::Int64, false),
            Field::new(format!("pad{id}"), DataType::Utf8, false),
        ])
    };
    // Every build matches a different subset of the probe keys, some of them twice.
    let input = |id: u64, rows: i64, width: usize| -> VecDeque<RowVector> {
        let key = |i: i64| i % PROBE_ROWS * (id as i64 + 1);
        (0..rows)
            .step_by(250)
            .map(|start| {
                let ids = start..(start + 250).min(rows);
                let keys: Vec<_> = ids.clone().map(|i| ScalarValue::Int64(key(i))).collect();
                let pads: Vec<_> = ids
                    .map(|i| ScalarValue::Utf8(format!("{i:0width$}")))
                    .collect();
                let columns = vec![
                    Vector::from_scalars(&DataType::Int64, &keys).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                ];
                RowVector::new(Arc::new(schema(id)), columns).unwrap()
            })
            .collect()
    };
    let source = |id: u64| PhysicalPlan::ExchangeSource {
        has_filter_or_reduction: false,
        estimated_base_rows: None,
        exchange_id: id,
        schema: schema(id),
    };
    let chain = |types: [JoinType; 3]| {
        (1..).zip(types).fold(source(0), |left, (id, join_type)| {
            let right = source(id);
            let schema = match join_type {
                JoinType::LeftSemi | JoinType::LeftAnti => left.schema(),
                _ => left.schema().merge(&right.schema()),
            };
            PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(left),
                right: Box::new(right),
                join_type,
                on: vec![(col("k0"), col(format!("k{id}")))],
                null_equals_null: vec![false],
                filter: None,
                schema,
                output_projection: None,
            }
        })
    };
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let run = |plan: &PhysicalPlan, wide: &[u64], drivers: usize, limit: Option<usize>| {
        let inputs: HashMap<u64, _> = (0..4)
            .map(|id| match id {
                0 => (id, input(id, PROBE_ROWS, 8)),
                _ if wide.contains(&id) => (id, input(id, 6_000, 400)),
                _ => (id, input(id, 500, 8)),
            })
            .collect();
        let inputs = Mutex::new(inputs);
        let dir = tempfile::tempdir().unwrap();
        let config = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(256)
            .with_morsel_size(500)
            .with_memory_limit_bytes(limit);
        let mut ctx = ExecutionContext::local(&config, &catalog);
        if let Some(bytes) = limit {
            ctx = ctx
                .with_memory_pool(MemoryPool::new(bytes))
                .with_spill_runtime(Arc::new(DiskSpillRuntime::new(dir.path())));
        }
        ctx.exchange_stream_override = Some(Arc::new(move |node| {
            let PhysicalPlan::ExchangeSource { exchange_id, .. } = node else {
                unreachable!()
            };
            let rows = inputs.lock().remove(exchange_id);
            let rows = rows.unwrap_or_else(|| panic!("exchange {exchange_id} opened twice"));
            Ok(Some(Arc::new(Drain(Mutex::new(rows))) as _))
        }));
        let (out, profile) = execute_node(plan, &ctx, &mut None).unwrap();
        let mut rows: Vec<_> = out
            .iter()
            .flat_map(|batch| {
                batch
                    .active_indices()
                    .map(|i| format!("{:?}", batch.get_row(i)))
            })
            .collect();
        rows.sort_unstable();
        (rows, format!("{profile:?}").matches("grace-spill").count())
    };
    for types in [
        [JoinType::Left, JoinType::Left, JoinType::Left],
        [JoinType::LeftSemi, JoinType::LeftAnti, JoinType::Inner],
        [JoinType::Inner, JoinType::LeftSemi, JoinType::LeftAnti],
    ] {
        let plan = chain(types);
        for wide in [&[1][..], &[2], &[3], &[1, 3], &[1, 2, 3]] {
            let (expected, _) = run(&plan, wide, 1, None);
            assert!(!expected.is_empty(), "{types:?} {wide:?}");
            for drivers in [1, 2] {
                let (rows, spilled) = run(&plan, wide, drivers, Some(1 << 20));
                assert_eq!(spilled, wide.len(), "{types:?} {wide:?} drivers={drivers}");
                assert!(rows == expected, "{types:?} {wide:?} drivers={drivers}");
            }
        }
    }
}

/// Short-circuiting a lower fallible join fed by a one-shot empty exchange must still guard
/// upper fallible joins above a `FULL JOIN` without reopening the already-drained exchange.
#[test]
fn empty_oneshot_exchange_guards_fallible_joins_across_full_join_without_reopening() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_exec::error::ExecError;
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;

    use crate::engine::ExchangeBatchStream;
    use crate::engine::HashMap;

    struct EmptyOnce;
    impl ExchangeBatchStream for EmptyOnce {
        fn next_batch(&self) -> exn::Result<Option<RowVector>, ExecError> {
            Ok(None)
        }
    }

    let make_schema = |name: &str| Schema::new(vec![Field::new(name, DataType::Int64, true)]);
    let fallible_right = |col_name: &str| {
        let schema = make_schema(col_name);
        PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Values {
                rows: vec![vec![ScalarValue::Int64(0)]],
                schema,
            }),
            predicate: binary(
                binary(lit(100i64), BinaryOp::Div, col(col_name)),
                BinaryOp::Eq,
                lit(1i64),
            ),
        }
    };

    let leaf_schema = make_schema("a");
    let right_schema = make_schema("b");
    let full_schema = leaf_schema.merge(&right_schema);

    let lower_semi = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::ExchangeSource {
            has_filter_or_reduction: false,
            estimated_base_rows: None,
            exchange_id: 1,
            schema: leaf_schema.clone(),
        }),
        right: Box::new(fallible_right("s1")),
        join_type: JoinType::LeftSemi,
        on: vec![(col("a"), col("s1"))],
        null_equals_null: vec![false],
        filter: None,
        schema: leaf_schema,
        output_projection: None,
    };
    let full_join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(lower_semi),
        right: Box::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: right_schema,
        }),
        join_type: JoinType::Full,
        on: vec![(col("a"), col("b"))],
        null_equals_null: vec![false],
        filter: None,
        schema: full_schema.clone(),
        output_projection: None,
    };
    let upper_semi = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(full_join),
        right: Box::new(fallible_right("s2")),
        join_type: JoinType::LeftSemi,
        on: vec![(col("b"), col("s2"))],
        null_equals_null: vec![false],
        filter: None,
        schema: full_schema,
        output_projection: None,
    };

    let opens = Arc::new(AtomicUsize::new(0));
    let opens_clone = Arc::clone(&opens);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let config = ExecutionConfig::default().with_num_drivers(1);
    let mut ctx = ExecutionContext::local(&config, &catalog);
    ctx.exchange_stream_override = Some(Arc::new(move |node| {
        let PhysicalPlan::ExchangeSource { exchange_id: 1, .. } = node else {
            unreachable!()
        };
        assert_eq!(
            opens_clone.fetch_add(1, Ordering::SeqCst),
            0,
            "one-shot exchange opened more than once"
        );
        Ok(Some(Arc::new(EmptyOnce) as _))
    }));

    let (batches, _) = execute_node(&upper_semi, &ctx, &mut None).unwrap();
    let rows: usize = batches.iter().map(|b| b.active_indices().count()).sum();
    assert_eq!(rows, 0);
    assert_eq!(opens.load(Ordering::SeqCst), 1);
}
