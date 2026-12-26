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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_io::DiskSpillRuntime;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::FrameBound;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFrame;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_test_kit::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

fn scan(name: &str, schema: &Schema) -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema.clone()),
    }
}

fn collect_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut out = Vec::new();
    for batch in batches {
        let dense = batch.compact();
        for r in 0..dense.num_rows {
            out.push(dense.columns.iter().map(|c| c.get_scalar(r)).collect());
        }
    }
    out
}

fn make_dataset(schema: &Schema, start: i64, rows: usize, pad_len: usize) -> Vec<RowVector> {
    let mut batches = Vec::new();
    let chunk_size = 50usize;
    for chunk in 0..(rows / chunk_size) {
        let mut ks = Vec::with_capacity(chunk_size);
        let mut vs = Vec::with_capacity(chunk_size);
        let mut ps = Vec::with_capacity(chunk_size);
        for i in 0..chunk_size {
            let id = start + (chunk * chunk_size + i) as i64;
            ks.push(ScalarValue::Int64(id % 97));
            vs.push(ScalarValue::Int64((id * 17) % 1009));
            ps.push(ScalarValue::Utf8(format!(
                "p_{id:05}_{}",
                "x".repeat(pad_len)
            )));
        }
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vs).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &ps).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    batches
}

fn run_spill_invariant(
    label: &str,
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    ordered: bool,
    limits: &[usize],
) {
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(50);
    let ref_ctx = ExecutionContext::local(&cfg, catalog);
    let (ref_batches, _) = execute_physical_plan(plan, &ref_ctx).unwrap();
    let expected = collect_rows(&ref_batches);
    let policy = if ordered {
        ResultPolicy::ordered()
    } else {
        ResultPolicy::unordered()
    };

    let mut observed_spill_success = false;
    for &limit in limits {
        let dir = tempfile::tempdir().unwrap();
        let spill: Arc<dyn SpillRuntime> =
            Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
        let pool = MemoryPool::new(limit);
        let ctx = ExecutionContext::local(&cfg, catalog)
            .with_memory_pool(Arc::clone(&pool))
            .with_spill_runtime(Arc::clone(&spill));

        let result: Result<Vec<RowVector>, _> =
            execute_physical_plan_stream(plan, &ctx).and_then(|stream| stream.collect());
        match result {
            Ok(batches) => {
                let actual = collect_rows(&batches);
                compare_rows(&expected, &actual, &policy)
                    .unwrap_or_else(|e| panic!("{label} limit={limit} result mismatch: {e}"));
                if spill.bytes_spilled() > 0 {
                    observed_spill_success = true;
                }
            }
            Err(err) => {
                assert_eq!(
                    err.code,
                    ErrorCode::MemoryLimitExceeded,
                    "{label} limit={limit} failed with non-OOM error: {err}"
                );
            }
        }
        assert!(
            pool.peak_bytes() <= pool.limit_bytes(),
            "{label} limit={limit} exceeded pool cap: peak={} > limit={}",
            pool.peak_bytes(),
            pool.limit_bytes()
        );
        drop(spill);
        assert_eq!(
            pool.reserved_bytes(),
            0,
            "{label} limit={limit} leaked {} reserved bytes",
            pool.reserved_bytes()
        );
    }
    assert!(
        observed_spill_success,
        "{label} never succeeded while spilling across limits {limits:?}"
    );
}

#[test]
fn all_spilling_operators_preserve_oracle_and_zero_leak_under_tight_pools() {
    let left_schema = Schema::new(vec![
        Field::new("lk", DataType::Int64, false),
        Field::new("lv", DataType::Int64, false),
        Field::new("lp", DataType::Utf8, false),
    ])
    .with_global_ids();
    let right_schema = Schema::new(vec![
        Field::new("rk", DataType::Int64, false),
        Field::new("rv", DataType::Int64, false),
        Field::new("rp", DataType::Utf8, false),
    ])
    .with_global_ids();

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "l".to_owned(),
            Arc::new(MemoryTableSource::new(
                "l",
                left_schema.clone(),
                make_dataset(&left_schema, 0, 900, 320),
            )) as Arc<dyn TableSource>,
        ),
        (
            "r".to_owned(),
            Arc::new(MemoryTableSource::new(
                "r",
                right_schema.clone(),
                make_dataset(&right_schema, 450, 900, 320),
            )) as Arc<dyn TableSource>,
        ),
    ]);

    let limits = [64 * 1024, 192 * 1024, 384 * 1024];

    // 1. Sort (external merge sort)
    let sort_plan = PhysicalPlan::Sort {
        input: Box::new(scan("l", &left_schema)),
        exprs: vec![
            SortExpr::new(col_ref(left_schema.field(0)), true, false),
            SortExpr::new(col_ref(left_schema.field(1)), false, false),
            SortExpr::new(col_ref(left_schema.field(2)), true, false),
        ],
    };
    run_spill_invariant("Sort", &sort_plan, &catalog, true, &limits);

    // 2. HashAgg (grouped aggregate with wide string key forcing external partition spill)
    let agg_schema = Schema::new(vec![
        Field::new("lp", DataType::Utf8, false),
        Field::new("sum_lv", DataType::Int64, true),
    ]);
    let agg_plan = PhysicalPlan::HashAgg {
        input: Box::new(scan("l", &left_schema)),
        group_exprs: vec![col_ref(left_schema.field(2))],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col_ref(left_schema.field(1))],
            distinct: false,
            order_by: vec![],
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        mode: HashAggMode::Single,
        schema: agg_schema,
        default_groups: vec![],
        default_key_positions: vec![],
    };
    run_spill_invariant("HashAgg", &agg_plan, &catalog, false, &limits);

    // 3. HashJoin (Grace hash join spill)
    let join_schema = Schema::new(
        left_schema
            .fields
            .iter()
            .chain(right_schema.fields.iter())
            .cloned()
            .collect(),
    );
    let join_plan = PhysicalPlan::HashJoin {
        left: Box::new(scan("l", &left_schema)),
        right: Box::new(scan("r", &right_schema)),
        on: vec![(
            col_ref(left_schema.field(0)),
            col_ref(right_schema.field(0)),
        )],
        join_type: JoinType::Inner,
        filter: None,
        schema: join_schema,
        output_projection: None,
        null_equals_null: vec![false],
        build_side: goose_exec::planner::BuildSide::Right,
    };
    run_spill_invariant("HashJoin", &join_plan, &catalog, false, &limits);

    // 4. Window (spilled partition sort + sliding frame)
    let mut win_fields = left_schema.fields.clone();
    win_fields.push(Field::new("w_sum", DataType::Int64, true));
    let win_schema = Schema::new(win_fields.into_vec());
    let win_plan = PhysicalPlan::Window {
        input: Box::new(scan("l", &left_schema)),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::Sum,
            args: vec![col_ref(left_schema.field(1))],
            partition_by: vec![col_ref(left_schema.field(0))],
            order_by: vec![SortExpr::new(col_ref(left_schema.field(1)), true, false)],
            frame: Some(WindowFrame::Rows {
                start: FrameBound::Preceding(8),
                end: FrameBound::CurrentRow,
            }),
            ignore_nulls: false,
            filter: None,
            data_type: DataType::Int64,
        }],
        partition_limit: None,
        partial: false,
        schema: win_schema,
    };
    run_spill_invariant("Window", &win_plan, &catalog, false, &limits);

    // 5. Lowered INTERSECT (null-safe LeftSemi join + deduplicating HashAgg)
    let set_plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(scan("l", &left_schema)),
            right: Box::new(scan("r", &right_schema)),
            on: left_schema
                .fields
                .iter()
                .zip(&right_schema.fields)
                .map(|(l, r)| (col_ref(l), col_ref(r)))
                .collect(),
            join_type: JoinType::LeftSemi,
            filter: None,
            schema: left_schema.clone(),
            output_projection: None,
            null_equals_null: vec![true; left_schema.len()],
            build_side: goose_exec::planner::BuildSide::Right,
        }),
        group_exprs: left_schema.fields.iter().map(col_ref).collect(),
        aggr_exprs: vec![],
        mode: HashAggMode::Single,
        schema: left_schema,
        default_groups: vec![],
        default_key_positions: vec![],
    };
    run_spill_invariant("SetOperation", &set_plan, &catalog, false, &limits);
}
