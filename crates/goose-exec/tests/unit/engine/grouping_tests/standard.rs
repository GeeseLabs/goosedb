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

//! Certified integer key domains, radix gating, and spill.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ProfileOperatorKind as Kind;
use goose_exec::config::ExecutionConfig;
use goose_exec::metrics::ExecutionProfileNode;
use goose_exec::metrics::OperatorMetrics;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::build_sparse_int64_join;
use crate::engine::ExecutionContext;
use crate::engine::grouping::standard::certified_multi_int_group_bounds;
use crate::engine::grouping::standard::certified_single_int_group_domain;
use crate::engine::grouping::standard::configure_parallel_groups_with_domain;
use crate::engine::steps::PipelineSource;
use crate::engine::steps::StreamStep;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

#[test]
fn bounded_integer_domain_radix_gate_guards_and_spills() {
    use std::any::Any;

    use goose_ir::Expr;
    use goose_vector::IoMorsel;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;

    struct BoundedIntSource {
        inner: goose_vector::MemoryTableSource,
        bounds: Option<(i128, i128)>,
    }

    impl TableSource for BoundedIntSource {
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_vector::IoError> {
            self.inner.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
            self.inner.read_morsel(morsel, batch_size)
        }
        fn integer_bounds(&self, column: &str) -> Option<(i128, i128)> {
            (column == "k").then_some(self.bounds).flatten()
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    let schema = Arc::new(
        Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("v", DataType::Int64, false),
        ])
        .with_global_ids(),
    );
    let k_col = goose_ir::col_ref(schema.field(0));
    let v_col = goose_ir::col_ref(schema.field(1));
    let make_source = |schema: &Arc<Schema>, hi| {
        let src: Arc<dyn TableSource> = Arc::new(BoundedIntSource {
            inner: goose_vector::MemoryTableSource::new("t", schema.as_ref().clone(), vec![]),
            bounds: Some((1, hi)),
        });
        PipelineSource::Table {
            scan_table: "t".into(),
            scan_pass: None,
            rf_meta: Default::default(),
            source: src,
            morsels: goose_vector::ScanMorsels::Fixed(vec![]),
            output_schema: Arc::clone(schema),
            infallible_filters: true,
            metrics: OperatorMetrics::new_arc(),
            name: "ScanExec (t)".into(),
            topn: None,
        }
    };

    // Multi-key perfect hashing can use temporal bounds. The single-key
    // radix gate relies on integer cardinality and keeps its narrower domain.
    for (ty, multi, single) in [
        (DataType::Int8, true, true),
        (DataType::UInt64, true, true),
        (DataType::Date32, true, false),
        (DataType::TimestampMicros, true, false),
        (DataType::Float64, false, false),
        (DataType::Boolean, false, false),
    ] {
        let input = Arc::new(Schema::new(vec![Field::nullable("k", ty.clone())]).with_global_ids());
        let source = make_source(&input, 4);
        let keys = [goose_ir::col_ref(input.field(0))];
        assert_eq!(
            certified_multi_int_group_bounds(&source, &[], &input, &keys),
            [multi.then_some((1, 4))],
            "{ty:?}"
        );
        assert_eq!(
            certified_single_int_group_domain(&source, &[], &input, &keys),
            single.then_some(5),
            "{ty:?}"
        );
    }

    let agg_exprs = vec![Expr::Aggregate {
        func: goose_ir::AggFunc::Sum,
        args: vec![v_col],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    }];
    let out_schema = Arc::new(
        Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("s", DataType::Int64, true),
        ])
        .with_global_ids(),
    );
    let catalog = HashMap::new();
    let config = ExecutionConfig {
        num_drivers: 4,
        ..Default::default()
    };

    let check_uses_radix = |source: &PipelineSource<'_>,
                            steps: &[StreamStep],
                            eff_schema: &Schema,
                            group_exprs: Vec<Expr>,
                            pool: Option<Arc<goose_exec::memory_pool::MemoryPool>>,
                            spill: bool|
     -> bool {
        let mut exec = HashAggExec::new(
            group_exprs,
            &agg_exprs,
            eff_schema,
            HashAggMode::Partial,
            Arc::clone(&out_schema),
            16,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(pool.as_ref());
        let mut ctx = ExecutionContext::local(&config, &catalog);
        ctx.memory_pool = pool;
        if spill {
            ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            )));
        }
        let max_groups =
            certified_single_int_group_domain(source, steps, eff_schema, &exec.group_exprs);
        configure_parallel_groups_with_domain(&mut exec, eff_schema, max_groups, &ctx);
        exec.uses_radix()
    };

    // 1. Bare integer key with small certified domain (1..=204_000) skips raw Radix.
    let small_src = make_source(&schema, 204_000);
    assert_eq!(
        certified_single_int_group_domain(&small_src, &[], &schema, std::slice::from_ref(&k_col)),
        Some(204_001)
    );
    assert!(
        !check_uses_radix(&small_src, &[], &schema, vec![k_col.clone()], None, false),
        "small certified integer domain should skip raw Radix staging"
    );

    // 2. Cast or expression on group key must NOT trigger the gate.
    let cast_key = Expr::Cast {
        expr: Box::new(k_col.clone()),
        data_type: DataType::Int64,
    };
    assert_eq!(
        certified_single_int_group_domain(
            &small_src,
            &[],
            &schema,
            std::slice::from_ref(&cast_key)
        ),
        None
    );
    assert!(check_uses_radix(
        &small_src,
        &[],
        &schema,
        vec![cast_key],
        None,
        false
    ));
    let add_key = Expr::BinaryExpr {
        left: Box::new(k_col.clone()),
        op: goose_ir::BinaryOp::Add,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Int64,
    };
    assert_eq!(
        certified_single_int_group_domain(&small_src, &[], &schema, std::slice::from_ref(&add_key)),
        None
    );
    assert!(check_uses_radix(
        &small_src,
        &[],
        &schema,
        vec![add_key],
        None,
        false
    ));

    // 3. Widened bounds (e.g. after write/append in a new table snapshot) fall back to Radix.
    let wide_src = make_source(&schema, 500_000);
    assert_eq!(
        certified_single_int_group_domain(&wide_src, &[], &schema, std::slice::from_ref(&k_col)),
        Some(500_001)
    );
    assert!(
        check_uses_radix(&wide_src, &[], &schema, vec![k_col.clone()], None, false),
        "widened integer bounds past threshold must keep Radix enabled"
    );

    // 4. Outer join probe-side column preserves domain (+1 NULL already counted), while build-side
    //    column is rejected.
    let build_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ])
    .with_global_ids();
    let mut b_key_field = build_schema.field(0).clone();
    b_key_field.nullable = true;
    let build_table = build_sparse_int64_join(
        build_schema,
        &[1, 2],
        Vector::from_scalars(
            &DataType::Int64,
            &[ScalarValue::Int64(10), ScalarValue::Int64(20)],
        )
        .unwrap(),
    );
    let join_out = Arc::new(Schema::new(vec![
        schema.field(0).clone(),
        schema.field(1).clone(),
        b_key_field,
    ]));
    let b_key_col = goose_ir::col_ref(join_out.field(2));
    let join_steps = vec![StreamStep::HashJoinProbe {
        table: build_table,
        probe_keys: vec![k_col.clone()].into(),
        residual_filter: None,
        probe_schema: schema.as_ref().clone(),
        output_schema: Arc::clone(&join_out),
        output_projection: Some((vec![0, 1], vec![0])),
        batch_size: 1024,
        early_stop: false,
        name: "HashJoinExec (Inner)".into(),
        right_profile: ExecutionProfileNode {
            kind: Kind::Values,
            rf_meta: Default::default(),
            operator: "ValuesExec".into(),
            metrics: Default::default(),
            children: vec![],
        },
    }];
    assert_eq!(
        certified_single_int_group_domain(
            &small_src,
            &join_steps,
            &join_out,
            std::slice::from_ref(&k_col)
        ),
        Some(204_001)
    );
    assert_eq!(
        certified_single_int_group_domain(&small_src, &join_steps, &join_out, &[b_key_col]),
        None,
        "build-side column must not inherit probe-side TableSource bounds"
    );

    // 5. Tight memory limit keeps Radix + spill enabled and spills cleanly to disk.
    let tight_pool = goose_exec::memory_pool::MemoryPool::new(2 * 1024 * 1024);
    assert!(
        check_uses_radix(
            &small_src,
            &[],
            &schema,
            vec![k_col.clone()],
            Some(Arc::clone(&tight_pool)),
            true,
        ),
        "tight memory pool must retain Radix for spill"
    );
    let mut batches = Vec::new();
    for chunk in 0..8_i64 {
        let ks: Vec<ScalarValue> = (0..4_096_i64)
            .map(|i| ScalarValue::Int64((chunk * 4_096 + i) % 16_384 + 1))
            .collect();
        let vs: Vec<ScalarValue> = (0..4_096_i64).map(|_| ScalarValue::Int64(1)).collect();
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let bounded_table: Arc<dyn TableSource> = Arc::new(BoundedIntSource {
        inner: goose_vector::MemoryTableSource::new("t", schema.as_ref().clone(), batches),
        bounds: Some((1, 16_384)),
    });
    let mut spill_catalog = HashMap::new();
    spill_catalog.insert("t".to_string(), bounded_table);
    let scan = PhysicalPlan::Scan {
        spec: goose_ir::TableScanSpec::new("t", schema.as_ref().clone()),
    };
    let agg_plan = PhysicalPlan::HashAgg {
        input: Box::new(scan),
        group_exprs: vec![k_col],
        aggr_exprs: agg_exprs.clone(),
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: out_schema.as_ref().clone(),
    };
    let spill_dir =
        std::env::temp_dir().join(format!("goose_bounded_domain_spill_{}", std::process::id()));
    let _ = std::fs::create_dir_all(&spill_dir);
    let spill_cfg = ExecutionConfig {
        num_drivers: 4,
        memory_limit_bytes: Some(512 * 1024),
        ..Default::default()
    };
    let mut spill_ctx = ExecutionContext::local(&spill_cfg, &spill_catalog);
    spill_ctx.memory_pool = Some(goose_exec::memory_pool::MemoryPool::new(512 * 1024));
    spill_ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
    let (out_batches, profile) = goose_exec::execute_physical_plan(&agg_plan, &spill_ctx).unwrap();
    let total_rows: usize = out_batches.iter().map(RowVector::active_rows).sum();
    assert_eq!(total_rows, 16_384);
    assert!(
        profile.root.as_ref().unwrap().metrics.spilled_bytes > 0,
        "tight memory budget should still spill bounded-domain HashAgg to disk"
    );
    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn streaming_distinct_matches_serial_with_nulls_global_empty_having_and_spill() {
    use std::collections::BTreeMap;
    use std::collections::BTreeSet;

    use goose_io::TableSource;
    use goose_ir::AggFunc;
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_ir::GlobalContext;
    use goose_ir::binary;
    use goose_ir::col_ref;
    use goose_ir::lit;
    use goose_test_kit::ResultPolicy;
    use goose_test_kit::comparison::compare_rows;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    let schema = Schema::from_fields([
        Field::nullable("g", DataType::Int32),
        Field::nullable("x", DataType::Int64),
        Field::nullable("p", DataType::Boolean),
    ])
    .with_global_ids();

    // The short batches straddle a tile. The key and one BIGINT alone
    // occupy 22,400 * 12 bytes, more than the 256 KiB spill budget.
    let mut reference = BTreeMap::<ScalarValue, (BTreeSet<i64>, i64)>::new();
    let mut batches = Vec::new();
    for (chunk, size) in [63, 64, 65, 2048].into_iter().cycle().take(40).enumerate() {
        let mut columns = [const { Vec::new() }; 3];
        for i in 0..size {
            let row = chunk * 2048 + i;
            let (g, x, p) = if i == 0 || i + 1 == size {
                // Group 64 sees {2,3} then {3,5}. Its final count and sum must be 3 and 10.
                let pair = if chunk.is_multiple_of(2) {
                    [2, 3]
                } else {
                    [3, 5]
                };
                (
                    ScalarValue::Int32(64),
                    Some(pair[usize::from(i != 0)]),
                    Some(true),
                )
            } else {
                let key = row % 64;
                let g = if key == 0 {
                    ScalarValue::Null(DataType::Int32)
                } else {
                    ScalarValue::Int32(key as i32)
                };
                // Group 1 has only NULL arguments. Group 2 has no true predicate.
                let x = (key != 1 && !row.is_multiple_of(17))
                    .then_some(((row * 13) % 500) as i64 - 100);
                let p = (!row.is_multiple_of(11)).then_some(key != 2 && !row.is_multiple_of(5));
                (g, x, p)
            };
            let (values, rows) = reference.entry(g.clone()).or_default();
            *rows += 1;
            if p == Some(true)
                && let Some(v) = x
            {
                values.insert(v);
            }
            columns[0].push(g);
            columns[1].push(x.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
            columns[2].push(p.map_or(ScalarValue::Null(DataType::Boolean), ScalarValue::Boolean));
        }
        batches.push(row_batch(&schema, &columns));
    }
    let filtered_rows: Vec<_> = reference
        .into_iter()
        .map(|(g, (values, rows))| {
            let sum = if values.is_empty() {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64(values.iter().copied().sum())
            };
            vec![
                g,
                ScalarValue::Int64(values.len() as i64),
                sum,
                ScalarValue::Int64(rows),
            ]
        })
        .collect();

    let table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
        "t",
        schema.clone(),
        batches,
    ));
    let empty_table: Arc<dyn TableSource> = Arc::new(goose_vector::MemoryTableSource::new(
        "empty_t",
        schema.clone(),
        vec![],
    ));
    let mut catalog = HashMap::new();
    catalog.insert("t".to_string(), table);
    catalog.insert("empty_t".to_string(), empty_table);

    let distinct = |func, filtered: bool| Expr::Aggregate {
        func,
        args: vec![col_ref(schema.field(1))],
        distinct: true,
        filter: filtered.then(|| Box::new(col_ref(schema.field(2)))),
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    };
    let grouped = |filtered: bool| {
        let mut aggr_exprs = vec![
            distinct(AggFunc::Count, filtered),
            distinct(AggFunc::Sum, filtered),
        ];
        let mut fields = vec![
            schema.field(0).clone(),
            Field::new("cnt", DataType::Int64, false),
            Field::nullable("tot", DataType::Int64),
        ];
        if filtered {
            aggr_exprs.push(goose_ir::count_star());
            fields.push(Field::new("rows", DataType::Int64, false));
        }
        PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Scan {
                spec: goose_ir::TableScanSpec::new("t", schema.clone()),
            }),
            group_exprs: vec![col_ref(schema.field(0))],
            aggr_exprs,
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(fields),
        }
    };
    let grouped_plan = grouped(false);
    let filtered_plan = grouped(true);
    let having_plan = PhysicalPlan::Filter {
        input: Box::new(grouped_plan.clone()),
        predicate: binary(col("cnt"), BinaryOp::Gt, lit(ScalarValue::Int64(0))),
    };
    let count_distinct = distinct(AggFunc::Count, false);
    let sum_distinct = distinct(AggFunc::Sum, false);
    let global_schema = Schema::new(vec![
        Field::new("cnt", DataType::Int64, false),
        Field::new("tot", DataType::Int64, true),
    ]);
    let global_plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("t", schema.clone()),
        }),
        group_exprs: vec![],
        aggr_exprs: vec![count_distinct.clone(), sum_distinct.clone()],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: global_schema.clone(),
    };
    let global_empty_plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("empty_t", schema.clone()),
        }),
        group_exprs: vec![],
        aggr_exprs: vec![count_distinct, sum_distinct],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: global_schema,
    };

    let collect_sorted = |plan: &PhysicalPlan, ctx: &ExecutionContext<'_>| {
        let (out, _) = goose_exec::execute_physical_plan(plan, ctx).unwrap();
        let mut rows = batches_to_rows(&out);
        rows.sort_unstable();
        rows
    };

    const LIMIT: usize = 256 * 1024;
    let spill_dir = tempfile::tempdir().unwrap();
    for primitives in ["0", "1"] {
        let host = GlobalContext::isolated()
            .independent_runtime()
            .parallelism(4)
            .env("GOOSE_EXEC_PRIMITIVES", primitives)
            .build();
        let _guard = host.enter();
        for drivers in [1, 4] {
            for limit in [None, Some(LIMIT)] {
                let cfg = ExecutionConfig::for_host(&host)
                    .with_num_drivers(drivers)
                    .with_batch_size(256)
                    .with_memory_limit_bytes(limit);
                let pool =
                    goose_exec::MemoryPool::for_host(limit.unwrap_or(usize::MAX), host.clone());
                let mut ctx =
                    ExecutionContext::local(&cfg, &catalog).with_memory_pool(pool.clone());
                if limit.is_some() {
                    ctx = ctx.with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(
                        spill_dir.path(),
                    )));
                }
                let actual = collect_sorted(&filtered_plan, &ctx);
                let case = format!("primitives={primitives}, drivers={drivers}, limit={limit:?}");
                compare_rows(&filtered_rows, &actual, &ResultPolicy::ordered())
                    .unwrap_or_else(|err| panic!("{case}: {err}"));
                if let Some(runtime) = &ctx.spill_runtime {
                    assert!(runtime.bytes_spilled() > 0, "{case}");
                    assert!(pool.peak_bytes() <= LIMIT, "{case}");
                }
                assert_eq!(pool.reserved_bytes(), 0, "{case}");
            }
        }
    }

    let serial_cfg = ExecutionConfig::default().with_num_drivers(1);
    let serial_ctx = ExecutionContext::local(&serial_cfg, &catalog);
    let par_cfg = ExecutionConfig::default().with_num_drivers(4);
    let par_ctx = ExecutionContext::local(&par_cfg, &catalog);
    let spill_cfg = par_cfg.clone().with_memory_limit_bytes(Some(LIMIT));
    let spill_ctx = ExecutionContext::local(&spill_cfg, &catalog)
        .with_memory_pool(goose_exec::MemoryPool::new(LIMIT))
        .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(spill_dir.path())));

    for (label, plan) in [
        ("grouped", &grouped_plan),
        ("having", &having_plan),
        ("global", &global_plan),
        ("global_empty", &global_empty_plan),
    ] {
        let expected = collect_sorted(plan, &serial_ctx);
        let par = collect_sorted(plan, &par_ctx);
        let spilled = collect_sorted(plan, &spill_ctx);
        assert_eq!(
            par, expected,
            "{label}: parallel streaming distinct mismatch"
        );
        assert_eq!(
            spilled, expected,
            "{label}: tight-memory spill streaming distinct mismatch"
        );
    }

    // Verify all-NULL group 1 emitted count=0, sum=NULL and NULL group key was preserved.
    let grouped_rows = collect_sorted(&grouped_plan, &par_ctx);
    let by_key: BTreeMap<ScalarValue, (ScalarValue, ScalarValue)> = grouped_rows
        .into_iter()
        .map(|row| (row[0].clone(), (row[1].clone(), row[2].clone())))
        .collect();
    assert_eq!(
        by_key.get(&ScalarValue::Int32(1)),
        Some(&(ScalarValue::Int64(0), ScalarValue::Null(DataType::Int64)))
    );
    assert!(by_key.contains_key(&ScalarValue::Null(DataType::Int32)));
    assert_eq!(
        collect_sorted(&global_empty_plan, &par_ctx),
        vec![vec![
            ScalarValue::Int64(0),
            ScalarValue::Null(DataType::Int64)
        ]]
    );
}

#[test]
fn raw_spill_rebinds_compiled_group_exprs_when_column_names_collide() {
    use goose_ir::AggFunc;
    use goose_ir::Expr;
    use goose_ir::lit;
    use goose_vector::FlatVector;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    let schema = Arc::new(Schema::new(vec![
        Field::new("value_0", DataType::Int64, false),
        Field::new("value_1", DataType::Int64, false),
    ]));
    // Separate input into multiple batches so bounded-memory raw spill exercises
    // both serial replay and multi-batch parallel replay + repartitioning, while
    // keeping value_0=1 with values 10 and 20 for the exact key-collision check.
    let mut batches = Vec::new();
    for chunk in 0..4i64 {
        let mut v0 = Vec::new();
        let mut v1 = Vec::new();
        if chunk == 0 {
            v0.extend([1i64, 1i64]);
            v1.extend([10i64, 20i64]);
        }
        let start = 2 + chunk * 100;
        let end = start + 100;
        for g in start..end {
            for j in 0..4i64 {
                v0.push(g);
                v1.push(g * 10 + j);
            }
        }
        batches.push(
            RowVector::new(
                Arc::clone(&schema),
                vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: goose_vector::AlignedBuffer::from_slice(&v0),
                        nulls: None,
                    }),
                    Vector::Flat(FlatVector::Int64 {
                        values: goose_vector::AlignedBuffer::from_slice(&v1),
                        nulls: None,
                    }),
                ],
            )
            .unwrap(),
        );
    }
    let mut catalog = HashMap::new();
    catalog.insert(
        "t".to_string(),
        Arc::new(MemoryTableSource::new(
            "t",
            schema.as_ref().clone(),
            batches,
        )) as Arc<dyn TableSource>,
    );

    let median_expr = Expr::Aggregate {
        func: AggFunc::Median,
        args: vec![col("value_1")],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    let out_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("med", DataType::Float64, true),
    ]);
    let plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Scan {
            spec: goose_ir::TableScanSpec::new("t", schema.as_ref().clone()),
        }),
        group_exprs: vec![col("value_0").add(lit(1i64))],
        aggr_exprs: vec![median_expr],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: out_schema,
    };

    let collect_sorted = |ctx: &ExecutionContext<'_>| {
        let (out, profile) = goose_exec::execute_physical_plan(&plan, ctx).unwrap();
        let mut rows = Vec::new();
        for b in &out {
            for r in b.active_indices() {
                rows.push(b.get_row(r));
            }
        }
        rows.sort();
        (rows, profile.aggregate_spilled_bytes())
    };

    let baseline_cfg = ExecutionConfig::default().with_num_drivers(1);
    let baseline_ctx = ExecutionContext::local(&baseline_cfg, &catalog);
    let (expected, _) = collect_sorted(&baseline_ctx);
    assert_eq!(
        expected[0],
        vec![ScalarValue::Int64(2), ScalarValue::Float64(15.0)]
    );

    let spill_dir = std::env::temp_dir().join(format!(
        "goose_raw_spill_group_rebind_{}",
        std::process::id()
    ));
    let _ = std::fs::create_dir_all(&spill_dir);
    for drivers in [1usize, 4] {
        let cfg = ExecutionConfig {
            num_drivers: drivers,
            memory_limit_bytes: Some(64 * 1024),
            ..Default::default()
        };
        let mut ctx = ExecutionContext::local(&cfg, &catalog);
        ctx.memory_pool = Some(goose_exec::memory_pool::MemoryPool::new(64 * 1024));
        ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
        let (actual, spilled_bytes) = collect_sorted(&ctx);
        assert!(
            spilled_bytes > 0,
            "expected raw spill to trigger for drivers={drivers}"
        );
        assert_eq!(
            actual, expected,
            "raw spill with colliding value_0 column names mismatched for drivers={drivers}"
        );
    }
    let _ = std::fs::remove_dir_all(&spill_dir);
}
