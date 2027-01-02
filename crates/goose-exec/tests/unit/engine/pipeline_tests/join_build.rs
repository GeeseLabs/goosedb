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

//! Join build reservations and grace retry output ordering.

use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::*;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_vector::RowVector;

use crate::engine::ExecutionContext;
use crate::engine::execute_node;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::join_build::BuiltJoin;
use crate::engine::pipeline::join_build::build_one_join;
use crate::engine::pipeline::sink::build_driver_sink;
use crate::engine::pipeline::sink::collect_global_sink_result;
use crate::engine::pull::PhysicalPullSink;
use crate::engine::steps::apply_steps_and_feed;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

#[test]
fn retained_join_build_reserves_for_its_probe_before_the_probe_opens() {
    let schema = |name| Schema::new(vec![Field::new(name, DataType::Int64, false)]);
    let values = |name| PhysicalPlan::Values {
        schema: schema(name),
        rows: vec![vec![ScalarValue::Int64(1)]],
    };
    let sorted = PhysicalPlan::Sort {
        input: Box::new(values("p")),
        exprs: vec![SortExpr::new(goose_ir::col("p"), true, false)],
    };
    let cte = PhysicalPlan::CteRef {
        id: 1,
        schema: schema("p"),
        partitioning: None,
    };
    let definition = crate::planner::PhysicalCteDef {
        id: 1,
        plan: sorted.clone(),
    };
    let with_cte = |body| PhysicalPlan::WithCtes {
        ctes: vec![definition.clone()],
        body: Box::new(body),
    };
    let r_schema = Schema::new(vec![
        Field::new("p", DataType::Int64, true),
        Field::new("tag", DataType::Int64, false),
        Field::new("n", DataType::Int64, false),
    ]);
    let lit = |n| Expr::Literal(ScalarValue::Int64(n));
    let rollup = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Expand {
            input: Box::new(values("p")),
            projections: vec![
                vec![goose_ir::col("p"), lit(0), goose_ir::col("p")],
                vec![
                    Expr::Literal(ScalarValue::Null(DataType::Int64)),
                    lit(1),
                    goose_ir::col("p"),
                ],
            ],
            schema: r_schema.clone(),
        }),
        group_exprs: vec![goose_ir::col("p"), goose_ir::col("tag")],
        aggr_exprs: vec![goose_ir::count_star()],
        mode: HashAggMode::Rollup,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: r_schema,
    };
    let config = ExecutionConfig {
        num_drivers: 1,
        batch_size: 128,
        ..Default::default()
    };
    let catalog = Default::default();
    let budget = 64 << 20;
    for (probe, buffered) in [
        (sorted, true),
        (with_cte(cte), true),
        (rollup, true),
        (with_cte(values("p")), false),
    ] {
        let mut fields = probe.schema().fields;
        fields.extend(schema("b").fields);
        let joined = Schema::new(fields.into_vec());
        let nominal =
            (probe.schema().nominal_row_bytes() + joined.nominal_row_bytes()) * config.batch_size;
        let join = PhysicalPlan::HashJoin {
            left: Box::new(probe),
            right: Box::new(values("b")),
            build_side: Default::default(),
            join_type: JoinType::Inner,
            on: vec![(goose_ir::col("p"), goose_ir::col("b"))],
            filter: None,
            null_equals_null: vec![],
            schema: joined,
            output_projection: None,
        };
        let cache = TestCteCache::default();
        let mut ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(goose_exec::MemoryPool::new(budget))
            .with_spill_runtime(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            )));
        ctx.set_cte_cache(&cache);
        let BuiltJoin::Full { table, .. } =
            build_one_join(&join, &Default::default(), None, None, vec![], true, &ctx).unwrap()
        else {
            panic!("small build should stay resident");
        };
        // The key pair owns both one-byte identifiers before sizing the child pool.
        let available = budget - 2 * (size_of::<Expr>() + 1);
        assert_eq!(
            table.build_pool_limit(),
            available - if buffered { available / 10 } else { nominal }
        );
        drop(table);
        let (rows, _) = execute_node(&join, &ctx, &mut None).unwrap();
        assert_eq!(rows.iter().map(RowVector::active_rows).sum::<usize>(), 1);
    }
}

#[test]
fn grace_retry_sink_defers_first_output_until_partition_reservations_drop() {
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering::Relaxed;

    let pool = goose_exec::MemoryPool::new(8192);
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let config = goose_exec::ExecutionConfig::default();
    let catalog = HashMap::new();
    let ctx = ExecutionContext::local(&config, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime);
    let rows = Arc::new(AtomicUsize::new(0));
    let written = rows.clone();
    let output = PhysicalPullSink::for_output(
        Arc::new(move |batch| {
            written.fetch_add(batch.num_rows, Relaxed);
            Ok(())
        }),
        pool.clone(),
        Arc::default(),
    );
    let kind = PipelineSinkKind::GracePull(&output);
    let mut sink = build_driver_sink(&kind, 0, 2, &ctx, &OperatorMetrics::new_arc()).unwrap();
    let mut table = MemoryReservation::new(Some(pool.clone()), "Grace retry table");
    table.try_grow(pool.limit_bytes()).unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = RowVector::new(
        schema,
        vec![goose_vector::Vector::new_constant(ScalarValue::Int64(4), 3)],
    )
    .unwrap();
    // This is the serial fallback's first batch for an idle first-pass driver.
    apply_steps_and_feed(batch, &[], &mut [], &mut sink, &ctx).unwrap();
    assert_eq!(rows.load(Relaxed), 0);
    drop(table);
    collect_global_sink_result(kind, vec![sink], false, &mut None, &ctx).unwrap();
    assert_eq!(rows.load(Relaxed), 3);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn join_key_copies_are_admitted_once_and_shared() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, false)]);
    let pool = goose_exec::MemoryPool::new(1 << 20);
    let long = goose_ir::col("x".repeat(2 << 20));
    let result = crate::engine::steps::join_keys(
        &[(long, goose_ir::col("s"))],
        &schema,
        &schema,
        None,
        Some(&pool),
    );
    assert_eq!(
        result.err().unwrap().code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    let narrow = Schema::new(vec![Field::new("s", DataType::Int32, false)]);
    let wide = Schema::new(vec![Field::new("s", DataType::Int64, false)]);
    let pair = crate::engine::steps::join_keys(
        &[(goose_ir::col("s"), goose_ir::col("s"))],
        &narrow,
        &wide,
        None,
        Some(&pool),
    )
    .unwrap();
    assert_eq!(pool.reserved_bytes(), 3 * size_of::<Expr>() + 2);
    drop(pair);
    let keys = [(
        Expr::InList {
            expr: Box::new(goose_ir::col("s")),
            list: (0..32)
                .map(|i| goose_ir::lit(format!("{i}{}", "x".repeat(65536))))
                .collect(),
            negated: false,
        },
        goose_ir::lit(true),
    )];
    let prepare = |pool: &Arc<goose_exec::MemoryPool>| {
        crate::engine::steps::join_keys(&keys, &schema, &schema, None, Some(pool))
    };
    assert_eq!(
        prepare(&goose_exec::MemoryPool::new(1 << 20))
            .err()
            .unwrap()
            .code,
        goose_ir::ErrorCode::MemoryLimitExceeded
    );
    let pool = goose_exec::MemoryPool::new(4 << 20);
    let (probe, build) = prepare(&pool).unwrap();
    let shared = probe.clone();
    assert_eq!(probe.as_ptr(), shared.as_ptr());
    drop((probe, build));
    assert!(pool.reserved_bytes() >= 2 << 20);
    drop(shared);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn tile_probe_admission_can_flush_the_downstream_sort_before_emitting_rows() {
    use goose_exec::FastPath;
    use goose_exec::FastPathSwitches;
    use goose_exec::test_utils::operators::sort::FinishSortParams;
    use goose_exec::test_utils::operators::sort::SortPrograms;
    use goose_exec::test_utils::operators::sort::finish_sort_states;
    use goose_vector::SpillRuntime;

    use crate::engine::steps::GlobalSinkResult;
    use crate::engine::steps::StreamStep;

    // Exercise both one batch and the late-bound split path.
    for batch_size in [1024, 512] {
        let config = ExecutionConfig {
            batch_size,
            num_drivers: 4,
            fast_paths: FastPathSwitches::disabling(
                [FastPath::JoinDirectProbe].into_iter().collect(),
            ),
            ..Default::default()
        };
        let pool = goose_exec::MemoryPool::new(1 << 20);
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let catalog = Default::default();
        let ctx = ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(disk.clone());
        let values = |name| PhysicalPlan::Values {
            schema: Schema::new(vec![Field::new(name, DataType::Int64, false)]),
            rows: (0..128).map(|k| vec![ScalarValue::Int64(k)]).collect(),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
        ]));
        let probe_schema = values("p").schema();
        let join = PhysicalPlan::HashJoin {
            left: Box::new(values("p")),
            right: Box::new(values("b")),
            build_side: Default::default(),
            join_type: JoinType::Inner,
            on: vec![(goose_ir::col("p"), goose_ir::col("b"))],
            filter: None,
            null_equals_null: vec![],
            schema: schema.as_ref().clone(),
            output_projection: None,
        };
        let BuiltJoin::Full {
            table,
            probe_keys,
            right_profile,
            ..
        } = build_one_join(&join, &Default::default(), None, None, vec![], true, &ctx).unwrap()
        else {
            panic!("expected an in-memory build")
        };
        let step = StreamStep::HashJoinProbe {
            table,
            probe_keys,
            right_profile,
            residual_filter: None,
            probe_schema: probe_schema.clone(),
            output_schema: schema.clone(),
            output_projection: None,
            batch_size: config.batch_size,
            early_stop: false,
            name: "HashJoinExec (Inner)".to_owned(),
        };
        let order = Arc::new(vec![SortExpr::new(goose_ir::col("p"), true, false)]);
        let metrics = OperatorMetrics::new_arc();
        let kind = PipelineSinkKind::Sort(
            schema.clone(),
            SortPrograms::new(order.clone()),
            metrics.clone(),
        );
        let mut sink = build_driver_sink(&kind, 0, 4, &ctx, &metrics).unwrap();
        let keys = (0..1024).rev().map(ScalarValue::Int64).collect::<Vec<_>>();
        let input = goose_test_kit::fixtures::row_batch(&probe_schema, std::slice::from_ref(&keys));
        let mut held = MemoryReservation::new(Some(pool.clone()), "sibling");
        // An empty sorter cannot free space for the probe. The original limit
        // must still apply, without leaking credit or emitting a prefix.
        held.try_grow(pool.available_bytes() - 4096).unwrap();
        let before = pool.reserved_bytes();
        let error = apply_steps_and_feed(
            input.clone(),
            std::slice::from_ref(&step),
            &mut [Default::default()],
            &mut sink,
            &ctx,
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::MemoryLimitExceeded);
        assert_eq!(pool.reserved_bytes(), before);
        held.clear();
        let buffered = goose_test_kit::fixtures::row_batch(&schema, &[keys.clone(), keys]);
        apply_steps_and_feed(buffered, &[], &mut [], &mut sink, &ctx).unwrap();
        assert_eq!(disk.bytes_spilled(), 0);
        held.try_grow(pool.available_bytes() - 4096).unwrap();
        let cancelled = ctx
            .clone()
            .with_shared_cancelled(Arc::new(std::sync::atomic::AtomicBool::new(true)));
        let error = apply_steps_and_feed(
            input.clone(),
            std::slice::from_ref(&step),
            &mut [Default::default()],
            &mut sink,
            &cancelled,
        )
        .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::Cancelled);
        assert_eq!(disk.bytes_spilled(), 0);
        assert_eq!(pool.reserved_bytes(), before);
        apply_steps_and_feed(input, &[step], &mut [Default::default()], &mut sink, &ctx).unwrap();
        assert!(disk.bytes_spilled() > 0);
        drop(held);
        let GlobalSinkResult::SortStates(states) =
            collect_global_sink_result(kind, vec![sink], false, &mut None, &ctx).unwrap()
        else {
            panic!("expected sort states")
        };
        let stream = finish_sort_states(
            states,
            FinishSortParams {
                schema,
                sort_exprs: &order,
                batch_size: config.batch_size,
                drivers: 4,
                fetch: None,
                skip: 0,
                memory_pool: Some(pool.clone()),
                spill_runtime: Some(disk.clone()),
                cancelled: None,
                parent_cancelled: None,
                metrics: &metrics,
            },
        )
        .unwrap();
        let mut expected =
            (0..1024).flat_map(|k| std::iter::repeat_n(k, if k < 128 { 2 } else { 1 }));
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in batch.active_indices() {
                let key = ScalarValue::Int64(expected.next().unwrap());
                assert_eq!(batch.get_row(row), [key.clone(), key]);
            }
        }
        assert_eq!(expected.next(), None);
        drop(stream);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        assert_eq!(disk.live_bytes(), 0);
    }
}
