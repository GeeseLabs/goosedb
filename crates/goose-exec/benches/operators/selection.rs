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

//! End-to-end pipeline benchmarks for zero-copy batch selection pass-through
//! (`Filter -> HashAgg`, `Filter -> Project -> HashAgg`, `LeftSemi HashJoin -> HashAgg`).

use std::collections::HashMap;
use std::sync::Arc;

use divan::Bencher;
use divan::counter::ItemsCount;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::planner::BuildSide;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::sum;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;
use goose_vector::source::TableSource;

const ROWS_PER_BATCH: usize = 4096;

fn wide_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("pred", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("p1", DataType::Utf8, false),
        Field::new("p2", DataType::Utf8, false),
        Field::new("p3", DataType::Int64, false),
        Field::new("p4", DataType::Int64, false),
        Field::new("p5", DataType::Int64, false),
    ]))
}

fn wide_batches(schema: &Arc<Schema>, num_batches: usize) -> Vec<RowVector> {
    let k: Vec<i64> = (0..ROWS_PER_BATCH).map(|i| (i % 64) as i64).collect();
    let pred: Vec<i64> = (0..ROWS_PER_BATCH)
        .map(|i| ((i * 37 + 13) % 100) as i64)
        .collect();
    let v: Vec<i64> = (0..ROWS_PER_BATCH).map(|i| (i % 1000) as i64).collect();
    let mut p1 = StringViewBuilder::with_capacity(ROWS_PER_BATCH);
    let mut p2 = StringViewBuilder::with_capacity(ROWS_PER_BATCH);
    for i in 0..ROWS_PER_BATCH {
        p1.append_str(&format!("payload-alpha-string-{:06}", i));
        p2.append_str(&format!("payload-beta-description-row-{:06}", i));
    }
    let p3: Vec<i64> = (0..ROWS_PER_BATCH).map(|i| i as i64 * 3).collect();
    let p4: Vec<i64> = (0..ROWS_PER_BATCH).map(|i| i as i64 * 7).collect();
    let p5: Vec<i64> = (0..ROWS_PER_BATCH).map(|i| i as i64 * 11).collect();

    let batch = RowVector::new(
        Arc::clone(schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&k),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&pred),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&v),
                nulls: None,
            }),
            Vector::Flat(p1.finish()),
            Vector::Flat(p2.finish()),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&p3),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&p4),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&p5),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    vec![batch; num_batches]
}

fn scan_plan(table: &str, schema: &Schema) -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec::new(table, schema.clone()),
    }
}

fn agg_schema() -> Schema {
    Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Int64, true),
    ])
}

#[divan::bench(args = [1, 10, 20, 50], sample_count = 7, sample_size = 1)]
fn filter_hash_agg(bencher: Bencher, pct: i64) {
    let num_batches = if super::smoke() { 4 } else { 128 };
    let schema = wide_schema();
    let batches = wide_batches(&schema, num_batches);
    let source = MemoryTableSource::new("fact", (*schema).clone(), batches);
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("fact".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
    let config = ExecutionConfig {
        num_drivers: 1,
        ..ExecutionConfig::default()
    };
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(scan_plan("fact", &schema)),
            predicate: binary(col("pred"), BinaryOp::Lt, lit(pct)),
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![sum(col("v"))],
        mode: HashAggMode::Single,
        schema: agg_schema(),
    };
    let ctx = ExecutionContext::local(&config, &catalog);
    let (check, _) = execute_physical_plan(&plan, &ctx).unwrap();
    assert!(!check.is_empty());
    bencher
        .counter(ItemsCount::new(ROWS_PER_BATCH * num_batches))
        .bench_local(|| {
            let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
            divan::black_box(out)
        });
}

#[divan::bench(args = [5, 20], sample_count = 7, sample_size = 1)]
fn filter_project_hash_agg(bencher: Bencher, pct: i64) {
    let num_batches = if super::smoke() { 4 } else { 128 };
    let schema = wide_schema();
    let batches = wide_batches(&schema, num_batches);
    let source = MemoryTableSource::new("fact", (*schema).clone(), batches);
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("fact".to_owned(), Arc::new(source) as Arc<dyn TableSource>)]);
    let config = ExecutionConfig {
        num_drivers: 1,
        ..ExecutionConfig::default()
    };
    let proj_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v1", DataType::Int64, false),
    ]);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(scan_plan("fact", &schema)),
                predicate: binary(col("pred"), BinaryOp::Lt, lit(pct)),
            }),
            exprs: vec![col("k"), binary(col("v"), BinaryOp::Add, lit(1i64))],
            schema: proj_schema,
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![sum(col("v1"))],
        mode: HashAggMode::Single,
        schema: agg_schema(),
    };
    let ctx = ExecutionContext::local(&config, &catalog);
    let (check, _) = execute_physical_plan(&plan, &ctx).unwrap();
    assert!(!check.is_empty());
    bencher
        .counter(ItemsCount::new(ROWS_PER_BATCH * num_batches))
        .bench_local(|| {
            let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
            divan::black_box(out)
        });
}

#[divan::bench(args = [5, 20], sample_count = 7, sample_size = 1)]
fn semi_join_hash_agg(bencher: Bencher, pct: i64) {
    let num_batches = if super::smoke() { 4 } else { 128 };
    let schema = wide_schema();
    let batches = wide_batches(&schema, num_batches);
    let dim_schema = Arc::new(Schema::new(vec![Field::new("dk", DataType::Int64, false)]));
    let dim_vals: Vec<ScalarValue> = (0..pct).map(ScalarValue::Int64).collect();
    let dim_batch = RowVector::new(
        Arc::clone(&dim_schema),
        vec![Vector::from_scalars(&DataType::Int64, &dim_vals).unwrap()],
    )
    .unwrap();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "fact".to_owned(),
            Arc::new(MemoryTableSource::new("fact", (*schema).clone(), batches))
                as Arc<dyn TableSource>,
        ),
        (
            "dim".to_owned(),
            Arc::new(MemoryTableSource::new(
                "dim",
                (*dim_schema).clone(),
                vec![dim_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let config = ExecutionConfig {
        num_drivers: 1,
        ..ExecutionConfig::default()
    };
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(scan_plan("fact", &schema)),
            right: Box::new(scan_plan("dim", &dim_schema)),
            join_type: JoinType::LeftSemi,
            on: vec![(col("pred"), col("dk"))],
            null_equals_null: vec![],
            filter: None,
            schema: (*schema).clone(),
            output_projection: None,
        }),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![sum(col("v"))],
        mode: HashAggMode::Single,
        schema: agg_schema(),
    };
    let ctx = ExecutionContext::local(&config, &catalog);
    let (check, _) = execute_physical_plan(&plan, &ctx).unwrap();
    assert!(!check.is_empty());
    bencher
        .counter(ItemsCount::new(ROWS_PER_BATCH * num_batches))
        .bench_local(|| {
            let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
            divan::black_box(out)
        });
}
