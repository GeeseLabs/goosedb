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

//! Elastic memory backpressure for `Union` pipelines, spill boundaries, and CTE branches.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::planner;
use goose_io::DiskSpillRuntime;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::count_star;
use goose_ir::lit;
use goose_ir::sum;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::ScanPlanStats;
use goose_vector::SpillRuntime;
use goose_vector::TableSource;

use crate::common::TestDir;
use crate::common::make_batch;

fn kvp_schema(k: &str, v: &str, p: &str) -> Schema {
    Schema::new(vec![
        Field::new(k, DataType::Int64, false),
        Field::new(v, DataType::Int64, false),
        Field::new(p, DataType::Utf8, false),
    ])
}

fn kvp_source(
    name: &str,
    schema: &Schema,
    rows: usize,
    batch_rows: usize,
    key_offset: i64,
    val_offset: i64,
    pad_len: usize,
) -> Arc<dyn TableSource> {
    let pad = "x".repeat(pad_len);
    let batches = (0..rows)
        .step_by(batch_rows)
        .map(|start| {
            let end = (start + batch_rows).min(rows);
            let ks = (start..end)
                .map(|i| ScalarValue::Int64(i as i64 + key_offset))
                .collect();
            let vs = (start..end)
                .map(|i| ScalarValue::Int64((i as i64) * 3 + val_offset))
                .collect();
            let ps = (start..end)
                .map(|i| ScalarValue::Utf8(format!("{pad}{i}")))
                .collect();
            make_batch(schema, vec![ks, vs, ps])
        })
        .collect();
    Arc::new(MemoryTableSource::new(name, schema.clone(), batches))
}

fn dim_source(
    name: &str,
    schema: &Schema,
    rows: usize,
    batch_rows: usize,
    pad_len: usize,
) -> Arc<dyn TableSource> {
    let pad = "d".repeat(pad_len);
    let batches = (0..rows)
        .step_by(batch_rows)
        .map(|start| {
            let end = (start + batch_rows).min(rows);
            let ks = (start..end).map(|i| ScalarValue::Int64(i as i64)).collect();
            let ps = (start..end)
                .map(|i| ScalarValue::Utf8(format!("{pad}{i}")))
                .collect();
            make_batch(schema, vec![ks, ps])
        })
        .collect();
    Arc::new(MemoryTableSource::new(name, schema.clone(), batches))
}

fn collect_rows(
    plan: &PhysicalPlan,
    config: &ExecutionConfig,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    limit_bytes: usize,
    preserve_order: bool,
) -> (Vec<Vec<ScalarValue>>, u64, usize) {
    let dir = TestDir::new("union_elastic_bp");
    let runtime = Arc::new(DiskSpillRuntime::new(dir.path()));
    let pool = MemoryPool::new(limit_bytes);
    let ctx = ExecutionContext::local(config, catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime.clone());
    let mut rows = Vec::new();
    for batch in execute_physical_plan_stream(plan, &ctx).unwrap() {
        let batch = batch.unwrap().compact();
        for row in 0..batch.num_rows {
            rows.push(batch.get_row(row));
        }
    }
    if !preserve_order {
        rows.sort();
    }
    assert!(
        pool.peak_bytes() > 0,
        "expected MemoryPool accounting to record peak_bytes > 0"
    );
    assert!(
        pool.peak_bytes() <= limit_bytes,
        "peak {} exceeded pool limit {}",
        pool.peak_bytes(),
        limit_bytes
    );
    assert_eq!(
        pool.reserved_bytes(),
        0,
        "MemoryPool must return to 0 reserved bytes after completion"
    );
    (rows, runtime.bytes_spilled(), pool.peak_bytes())
}

fn assert_ample_vs_tight(
    label: &str,
    plan: &PhysicalPlan,
    config: &ExecutionConfig,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    tight_limit: usize,
    preserve_order: bool,
) {
    const AMPLE_LIMIT: usize = 64 << 20;
    let (ample_rows, ample_spilled, _) =
        collect_rows(plan, config, catalog, AMPLE_LIMIT, preserve_order);
    assert_eq!(
        ample_spilled, 0,
        "{label}: ample 64 MiB bounded pool must not spill to disk"
    );
    assert!(
        !ample_rows.is_empty(),
        "{label}: test query must produce non-empty results"
    );

    let (tight_rows, tight_spilled, _) =
        collect_rows(plan, config, catalog, tight_limit, preserve_order);
    assert!(
        tight_spilled > 0,
        "{label}: tight {} KiB pool must spill cleanly to disk",
        tight_limit >> 10
    );
    assert_eq!(
        tight_rows, ample_rows,
        "{label}: tight-pool spill output drifted from ample-pool output"
    );
}

#[test]
fn union_elastic_backpressure_ample_vs_tight_matrix() {
    let base_schema = kvp_schema("k", "v", "pad");
    let dim_schema = Schema::new(vec![
        Field::new("dk", DataType::Int64, false),
        Field::new("dpad", DataType::Utf8, false),
    ]);
    let joined_schema = Schema::new(
        base_schema
            .fields()
            .iter()
            .chain(dim_schema.fields().iter())
            .cloned()
            .collect(),
    );
    let agg_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
        Field::new("cnt", DataType::Int64, false),
    ]);

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "left_a".to_owned(),
            kvp_source("left_a", &base_schema, 3072, 128, 0, 1, 96),
        ),
        (
            "left_b".to_owned(),
            kvp_source("left_b", &base_schema, 3072, 128, 512, 7, 96),
        ),
        (
            "dim_small".to_owned(),
            dim_source("dim_small", &dim_schema, 2048, 128, 24),
        ),
        (
            "dim_grace".to_owned(),
            dim_source("dim_grace", &dim_schema, 4096, 128, 128),
        ),
    ]);

    let scan_base = |name: &str| PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, base_schema.clone()),
    };
    let scan_dim = |name: &str| PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, dim_schema.clone()),
    };
    let join_to_base = |left: PhysicalPlan, right_name: &str| PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(left),
            right: Box::new(scan_dim(right_name)),
            join_type: JoinType::Inner,
            on: vec![(col("k"), col("dk"))],
            filter: None,
            null_equals_null: vec![],
            output_projection: None,
            schema: joined_schema.clone(),
        }),
        exprs: vec![col("k"), col("v"), col("pad")],
        schema: base_schema.clone(),
    };
    let agg_over = |input: PhysicalPlan| PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(input),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![sum(col("v")), count_star()],
        default_groups: vec![],
        default_key_positions: vec![],
        mode: HashAggMode::Single,
        schema: agg_schema.clone(),
    };

    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(256)
        .with_batch_size(128);

    // 1. Union([Scan, HashJoin]) -> HashAgg: ample 64 MiB keeps groups resident across the stateful
    //    HashJoin branch (0 spill bytes), while tight 384 KiB flushes and spills cleanly.
    let union_join = PhysicalPlan::Union {
        inputs: vec![
            scan_base("left_a"),
            join_to_base(scan_base("left_b"), "dim_small"),
        ],
        schema: base_schema.clone(),
    };
    assert_ample_vs_tight(
        "union_hashagg",
        &agg_over(union_join.clone()),
        &config,
        &catalog,
        384 << 10,
        false,
    );

    // 2. Union -> Grace HashJoin -> HashAgg and Sort: ample 64 MiB keeps join + downstream in RAM
    //    (0 spill bytes), while tight 384 KiB overflows the join to Grace and spills cleanly.
    let union_scans = PhysicalPlan::Union {
        inputs: vec![scan_base("left_a"), scan_base("left_b")],
        schema: base_schema.clone(),
    };
    let union_grace_join = join_to_base(union_scans.clone(), "dim_grace");
    assert_ample_vs_tight(
        "union_grace_hashagg",
        &agg_over(union_grace_join.clone()),
        &config,
        &catalog,
        384 << 10,
        false,
    );
    let union_grace_sort = PhysicalPlan::Sort {
        input: Box::new(union_grace_join),
        exprs: vec![
            SortExpr::new(col("k"), true, false),
            SortExpr::new(col("v"), true, false),
        ],
    };
    assert_ample_vs_tight(
        "union_grace_sort",
        &union_grace_sort,
        &config,
        &catalog,
        384 << 10,
        true,
    );

    // 3. Union([Scan, HashJoin]) -> Sort: streams directly into SpillableSort without sealing the
    //    Union (0 spill bytes at 64 MiB, clean spill + exact sort order at 384 KiB).
    let union_sort = PhysicalPlan::Sort {
        input: Box::new(union_join.clone()),
        exprs: vec![
            SortExpr::new(col("k"), false, false),
            SortExpr::new(col("v"), true, false),
        ],
    };
    assert_ample_vs_tight(
        "union_sort",
        &union_sort,
        &config,
        &catalog,
        384 << 10,
        true,
    );

    // 4. Union -> TopN: fits in 64 MiB without sealing (0 spill bytes), seals & spills cleanly
    //    under a tight 256 KiB pool with exact Top-K parity.
    let union_topn = PhysicalPlan::TopN {
        input: Box::new(union_scans),
        exprs: vec![
            SortExpr::new(col("k"), false, false),
            SortExpr::new(col("v"), false, false),
        ],
        fetch: 512,
    };
    assert_ample_vs_tight(
        "union_topn",
        &union_topn,
        &config,
        &catalog,
        256 << 10,
        true,
    );

    // 5. Multi-branch CTE Union -> HashAgg: transitions across both an unmaterialized CteRef
    //    (branch 0 -> 1) and a materialized CTE feeding a HashJoin (branch 1 -> 2).
    let cte_ref = PhysicalPlan::CteRef {
        id: 1,
        schema: base_schema.clone(),
        partitioning: None,
    };
    let multi_cte_union = PhysicalPlan::WithCtes {
        ctes: vec![planner::PhysicalCteDef {
            id: 1,
            plan: scan_base("left_a"),
        }],
        body: Box::new(agg_over(PhysicalPlan::Union {
            inputs: vec![
                scan_base("left_b"),
                cte_ref.clone(),
                join_to_base(cte_ref, "dim_small"),
            ],
            schema: base_schema.clone(),
        })),
    };
    assert_ample_vs_tight(
        "multi_branch_cte_union_hashagg",
        &multi_cte_union,
        &config,
        &catalog,
        384 << 10,
        false,
    );

    // 6. Union([Scan, HashJoin]) -> Project -> Collect (SpillBoundary): execute_physical_plan
    //    materializes via SpillBoundary; stays resident at 64 MiB (0 spill bytes) and flushes
    //    cleanly via boundary backpressure at 384 KiB.
    let union_collect = PhysicalPlan::Project {
        input: Box::new(union_join),
        exprs: vec![col("k"), col("v")],
        schema: Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ]),
    };
    let collect_materialized = |limit_bytes: usize| {
        let dir = TestDir::new("union_collect_boundary");
        let runtime = Arc::new(DiskSpillRuntime::new(dir.path()));
        let pool = MemoryPool::new(limit_bytes);
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(runtime.clone());
        let (batches, _) = execute_physical_plan(&union_collect, &ctx).unwrap();
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
            .collect();
        rows.sort();
        assert!(pool.peak_bytes() > 0 && pool.peak_bytes() <= limit_bytes);
        assert_eq!(pool.reserved_bytes(), 0);
        (rows, runtime.bytes_spilled())
    };
    let (ample_collect_rows, ample_collect_spilled) = collect_materialized(64 << 20);
    assert_eq!(
        ample_collect_spilled, 0,
        "union_spill_boundary_collect: ample 64 MiB bounded pool must not spill"
    );
    let (tight_collect_rows, tight_collect_spilled) = collect_materialized(384 << 10);
    assert!(
        tight_collect_spilled > 0,
        "union_spill_boundary_collect: tight 384 KiB pool must spill via SpillBoundary"
    );
    assert_eq!(tight_collect_rows, ample_collect_rows);
}

#[test]
fn union_streaming_topn_and_filtered_sort_avoid_eager_seal_spill() {
    // Raw Union exceeds half of the 4 MiB constrained pool (~3 MiB > 2 MiB), so eagerly sealing
    // the Union before TopN(16) or before a selective Filter -> Sort would trip boundary pressure
    // and spill raw rows to disk. Streaming directly keeps peak memory small and spills 0 bytes.
    let schema = kvp_schema("k", "v", "pad");
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "b1".to_owned(),
            kvp_source("b1", &schema, 8_192, 256, 0, 1, 180),
        ),
        (
            "b2".to_owned(),
            kvp_source("b2", &schema, 8_192, 256, 8_192, 2, 180),
        ),
    ]);
    let union = PhysicalPlan::Union {
        inputs: ["b1", "b2"]
            .into_iter()
            .map(|name| PhysicalPlan::Scan {
                spec: TableScanSpec::new(name, schema.clone()),
            })
            .collect(),
        schema,
    };

    let topn = PhysicalPlan::TopN {
        input: Box::new(union.clone()),
        exprs: vec![SortExpr::new(col("k"), false, false)],
        fetch: 16,
    };
    let filtered_sort = PhysicalPlan::Sort {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(union),
            predicate: binary(col("k"), BinaryOp::Lt, lit(64_i64)),
        }),
        exprs: vec![SortExpr::new(col("k"), true, false)],
    };

    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(512)
        .with_batch_size(256);

    for (label, plan, expected_len) in [("topn_16", topn, 16), ("filtered_sort", filtered_sort, 64)]
    {
        let (rows, spilled, peak) = collect_rows(&plan, &config, &catalog, 4 << 20, true);
        assert_eq!(rows.len(), expected_len, "{label}");
        assert_eq!(
            spilled, 0,
            "{label}: streaming Union sink must not trigger eager seal spill (peak={peak})"
        );
        let (ref_batches, _) =
            execute_physical_plan(&plan, &ExecutionContext::local(&config, &catalog)).unwrap();
        let ref_rows: Vec<_> = ref_batches
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
            .collect();
        assert_eq!(rows, ref_rows, "{label}: result parity with unbounded run");
    }
}

struct OpenCheckingSource {
    inner: MemoryTableSource,
    require_empty_pool: Option<Arc<MemoryPool>>,
}

impl TableSource for OpenCheckingSource {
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
        req: ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        if let Some(pool) = &self.require_empty_pool {
            assert_eq!(
                pool.reserved_bytes(),
                0,
                "SpillBoundary must release resident prefix and coalescer tail before stateful branch"
            );
        }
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

#[test]
fn union_spill_boundary_flushes_partial_coalescer_tail_under_tight_memory() {
    let schema = kvp_schema("k", "v", "pad");
    let inner_agg_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("total", DataType::Int64, true),
    ]);
    let proj_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);

    // 700 rows with batch_size=128 leaves a non-empty coalesced tail (60 rows) plus resident
    // prefix below 50% of the 384 KiB pool after branch 0 completes.
    let first = kvp_source("first", &schema, 700, 128, 0, 1, 64);
    let second_batches: Vec<_> = (0..512)
        .step_by(128)
        .map(|start| {
            let end = (start + 128).min(512);
            make_batch(
                &schema,
                vec![
                    (start..end).map(|i| ScalarValue::Int64(i as i64)).collect(),
                    (start..end)
                        .map(|i| ScalarValue::Int64(i as i64 + 1000))
                        .collect(),
                    (start..end)
                        .map(|i| ScalarValue::Utf8(format!("b2_{i}")))
                        .collect(),
                ],
            )
        })
        .collect();

    let config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(128);
    // Branch 1 is a blocking HashAgg so `second.plan_morsels` opens before any operator reserves
    // bytes; SpillBoundary must flush both its resident prefix and its 60-row coalescer tail to 0.
    let branch_one = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("second", schema.clone()),
            }),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![sum(col("v"))],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Single,
            schema: inner_agg_schema,
        }),
        exprs: vec![col("k"), col("total")],
        schema: proj_schema.clone(),
    };
    let branch_zero = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("first", schema.clone()),
        }),
        exprs: vec![col("k"), col("v")],
        schema: proj_schema.clone(),
    };
    let plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Union {
            inputs: vec![branch_zero, branch_one],
            schema: proj_schema.clone(),
        }),
        exprs: vec![col("k"), col("v")],
        schema: proj_schema,
    };

    // Tight 384 KiB pool: SpillBoundary flushes resident prefix + 60-row coalescer tail before
    // branch 1 opens (asserted inside OpenCheckingSource::plan_morsels), preserving every row.
    let tight_pool = MemoryPool::new(384 << 10);
    let tight_catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("first".to_owned(), Arc::clone(&first)),
        (
            "second".to_owned(),
            Arc::new(OpenCheckingSource {
                inner: MemoryTableSource::new("second", schema.clone(), second_batches.clone()),
                require_empty_pool: Some(tight_pool.clone()),
            }) as Arc<dyn TableSource>,
        ),
    ]);
    let tight_dir = TestDir::new("union_boundary_tail_tight");
    let tight_rt = Arc::new(DiskSpillRuntime::new(tight_dir.path()));
    let tight_ctx = ExecutionContext::local(&config, &tight_catalog)
        .with_memory_pool(tight_pool.clone())
        .with_spill_runtime(tight_rt.clone());
    let (tight_batches, _) = execute_physical_plan(&plan, &tight_ctx).unwrap();
    let mut tight_rows: Vec<_> = tight_batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
        .collect();
    tight_rows.sort();
    assert_eq!(tight_rows.len(), 700 + 512);
    assert!(tight_rt.bytes_spilled() > 0);
    assert_eq!(tight_pool.reserved_bytes(), 0);

    // Ample 64 MiB pool: zero spill bytes, exact same rows, zero leaks.
    let ample_pool = MemoryPool::new(64 << 20);
    let ample_catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("first".to_owned(), first),
        (
            "second".to_owned(),
            Arc::new(MemoryTableSource::new("second", schema, second_batches))
                as Arc<dyn TableSource>,
        ),
    ]);
    let ample_dir = TestDir::new("union_boundary_tail_ample");
    let ample_rt = Arc::new(DiskSpillRuntime::new(ample_dir.path()));
    let ample_ctx = ExecutionContext::local(&config, &ample_catalog)
        .with_memory_pool(ample_pool.clone())
        .with_spill_runtime(ample_rt.clone());
    let (ample_batches, _) = execute_physical_plan(&plan, &ample_ctx).unwrap();
    let mut ample_rows: Vec<_> = ample_batches
        .iter()
        .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
        .collect();
    ample_rows.sort();
    assert_eq!(ample_rows, tight_rows);
    assert_eq!(ample_rt.bytes_spilled(), 0);
    assert!(ample_pool.peak_bytes() > 0);
    assert_eq!(ample_pool.reserved_bytes(), 0);
}
