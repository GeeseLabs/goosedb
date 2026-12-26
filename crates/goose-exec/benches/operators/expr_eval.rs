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

use divan::Bencher;
use divan::counter::ItemsCount;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::planner::BuildSide;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::col_typed;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::scalar_fn;
use goose_ir::variant::parse_json;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

fn single_driver_config() -> ExecutionConfig {
    ExecutionConfig {
        num_drivers: 1,
        batch_size: 4096,
        ..ExecutionConfig::default()
    }
}

#[divan::bench(sample_count = 10, sample_size = 1)]
fn subquery_join_residual_filter(bencher: Bencher) {
    let left_batches_n = if super::smoke() { 4 } else { 32 };
    let left_per_batch = 256usize;
    let right_rows = 512usize;

    // The subquery executor projects residual inputs by bound column ID.
    let left_schema = Arc::new(Schema::new(vec![
        Field::new("lk", DataType::Int64, false).with_id(next_column_id()),
        Field::new("l_code", DataType::Int64, false).with_id(next_column_id()),
    ]));
    let right_schema = Arc::new(Schema::new(vec![
        Field::new("rk", DataType::Int64, false).with_id(next_column_id()),
        Field::new("r_tag", DataType::Utf8, false).with_id(next_column_id()),
        Field::new("r_code", DataType::Int64, false).with_id(next_column_id()),
    ]));

    let mut left_batches = Vec::with_capacity(left_batches_n);
    for b in 0..left_batches_n {
        let base = (b * left_per_batch) as i64;
        let lk: Vec<_> = (0..left_per_batch as i64)
            .map(|i| ScalarValue::Int64((base + i) % 64))
            .collect();
        let l_code: Vec<_> = (0..left_per_batch as i64)
            .map(|i| ScalarValue::Int64((base + i) % 16))
            .collect();
        left_batches.push(
            RowVector::new(
                left_schema.clone(),
                vec![
                    Vector::from_scalars(&DataType::Int64, &lk).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &l_code).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let rk: Vec<_> = (0..right_rows as i64)
        .map(|i| ScalarValue::Int64(i % 64))
        .collect();
    let r_tag: Vec<_> = (0..right_rows)
        .map(|i| ScalarValue::Utf8(format!("prefix_{}_tag_{}", i % 7, i % 11)))
        .collect();
    let r_code: Vec<_> = (0..right_rows as i64)
        .map(|i| ScalarValue::Int64(i % 16))
        .collect();
    let right_batch = RowVector::new(
        right_schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int64, &rk).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &r_tag).unwrap(),
            Vector::from_scalars(&DataType::Int64, &r_code).unwrap(),
        ],
    )
    .unwrap();

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "left_t".into(),
        Arc::new(MemoryTableSource::new(
            "left_t",
            left_schema.as_ref().clone(),
            left_batches,
        )),
    );
    catalog.insert(
        "right_t".into(),
        Arc::new(MemoryTableSource::new(
            "right_t",
            right_schema.as_ref().clone(),
            vec![right_batch],
        )),
    );

    let out_schema = Schema::new(vec![
        left_schema.field(0).clone(),
        left_schema.field(1).clone(),
        Field::new("mark", DataType::Boolean, true).with_id(next_column_id()),
    ]);
    let residual = binary(
        scalar_fn(
            ScalarFunc::Like,
            vec![col_ref(right_schema.field(1)), lit("%tag_3%")],
        ),
        BinaryOp::And,
        Expr::InList {
            expr: Box::new(col_ref(right_schema.field(2))),
            list: vec![
                lit(1_i64),
                lit(3_i64),
                lit(5_i64),
                lit(7_i64),
                lit(9_i64),
                lit(11_i64),
            ],
            negated: false,
        },
    );
    let plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("left_t", left_schema.as_ref().clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("right_t", right_schema.as_ref().clone()),
        }),
        schema: out_schema,
        build_side: BuildSide::Right,
        join_type: JoinType::LeftMark,
        on: vec![(
            binary(col_ref(left_schema.field(0)), BinaryOp::Add, lit(0_i64)),
            binary(col_ref(right_schema.field(0)), BinaryOp::Add, lit(0_i64)),
        )],
        filter: Some(residual),
        null_equals_null: vec![false],
        output_projection: None,
    };

    let config = single_driver_config();
    let ctx = ExecutionContext::local(&config, &catalog);
    let total_rows = left_batches_n * left_per_batch;
    if super::smoke() {
        let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(
            out.iter().map(RowVector::active_rows).sum::<usize>(),
            total_rows
        );
        for batch in &out {
            for row in batch.active_indices() {
                let ScalarValue::Int64(key) = batch.column(0).get_scalar(row) else {
                    panic!("expected an integer join key");
                };
                let expected = (key as usize..right_rows)
                    .step_by(64)
                    .any(|i| i % 11 == 3 && matches!(i % 16, 1 | 3 | 5 | 7 | 9 | 11));
                assert_eq!(
                    batch.column(2).get_scalar(row),
                    ScalarValue::Boolean(expected)
                );
            }
        }
    }
    bencher
        .counter(ItemsCount::new(total_rows))
        .bench_local(|| {
            let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
            divan::black_box(out.iter().map(|b| b.active_rows()).sum::<usize>())
        });
}

#[divan::bench(sample_count = 10, sample_size = 1)]
fn unnest_outer_on_filter(bencher: Bencher) {
    let n_batches = if super::smoke() { 4 } else { 32 };
    let rows_per_batch = 512usize;
    let in_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("arr", DataType::Variant, false),
    ]));

    let mut batches = Vec::with_capacity(n_batches);
    for b in 0..n_batches {
        let mut ids = Vec::with_capacity(rows_per_batch);
        let mut arrs = Vec::with_capacity(rows_per_batch);
        for r in 0..rows_per_batch {
            let id = (b * rows_per_batch + r) as i64;
            ids.push(ScalarValue::Int64(id));
            let elems = [
                format!("tag_{}", id % 12),
                format!("tag_{}", (id + 1) % 12),
                format!("tag_{}", (id + 2) % 12),
                format!("tag_{}", (id + 3) % 12),
            ];
            let json = format!(
                "[\"{}\",\"{}\",\"{}\",\"{}\"]",
                elems[0], elems[1], elems[2], elems[3]
            );
            arrs.push(ScalarValue::Variant(parse_json(&json).unwrap()));
        }
        batches.push(
            RowVector::new(
                in_schema.clone(),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Variant, &arrs).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "t".into(),
        Arc::new(MemoryTableSource::new(
            "t",
            in_schema.as_ref().clone(),
            batches,
        )),
    );

    let elem_str = Expr::Cast {
        expr: Box::new(col_typed(None, "elem", DataType::Variant)),
        data_type: DataType::Utf8,
    };
    let outer_on = binary(
        scalar_fn(ScalarFunc::Like, vec![elem_str.clone(), lit("tag_1%")]),
        BinaryOp::Or,
        Expr::InList {
            expr: Box::new(elem_str),
            list: vec![lit("tag_2"), lit("tag_3"), lit("tag_4"), lit("tag_5")],
            negated: false,
        },
    );
    let plan = PhysicalPlan::Unnest {
        mode: goose_ir::UnnestMode::Unnest,
        outer_on: Some(outer_on),
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t", in_schema.as_ref().clone()),
        }),
        exprs: vec![col_typed(None, "arr", DataType::Variant)],
        fields: vec![Field::new("elem", DataType::Variant, true)],
    };

    let config = single_driver_config();
    let ctx = ExecutionContext::local(&config, &catalog);
    let total_rows = n_batches * rows_per_batch * 4;
    bencher
        .counter(ItemsCount::new(total_rows))
        .bench_local(|| {
            let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
            divan::black_box(out.iter().map(|b| b.active_rows()).sum::<usize>())
        });
}

#[divan::bench(sample_count = 10, sample_size = 1)]
fn filter_project_compiled(bencher: Bencher) {
    let n_batches = if super::smoke() { 4 } else { 32 };
    let rows_per_batch = 4096usize;
    let in_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));

    let mut batches = Vec::with_capacity(n_batches);
    for b in 0..n_batches {
        let base = (b * rows_per_batch) as i64;
        let k: Vec<_> = (0..rows_per_batch as i64)
            .map(|i| ScalarValue::Int64((base + i) % 100))
            .collect();
        let v: Vec<_> = (0..rows_per_batch as i64)
            .map(|i| ScalarValue::Int64(base + i))
            .collect();
        let tag: Vec<_> = (0..rows_per_batch)
            .map(|i| ScalarValue::Utf8(format!("item_{}_cat_{}", i % 13, i % 5)))
            .collect();
        batches.push(
            RowVector::new(
                in_schema.clone(),
                vec![
                    Vector::from_scalars(&DataType::Int64, &k).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &v).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &tag).unwrap(),
                ],
            )
            .unwrap(),
        );
    }

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "t".into(),
        Arc::new(MemoryTableSource::new(
            "t",
            in_schema.as_ref().clone(),
            batches,
        )),
    );

    let pred = binary(
        Expr::InList {
            expr: Box::new(col_typed(None, "k", DataType::Int64)),
            list: (0..20_i64).map(lit).collect(),
            negated: false,
        },
        BinaryOp::And,
        scalar_fn(
            ScalarFunc::Like,
            vec![col_typed(None, "tag", DataType::Utf8), lit("%cat_2")],
        ),
    );
    let out_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("adj", DataType::Int64, false),
    ]);
    let adj = Expr::Case {
        operand: None,
        when_then: vec![(
            binary(
                col_typed(None, "k", DataType::Int64),
                BinaryOp::Lt,
                lit(10_i64),
            ),
            binary(
                col_typed(None, "v", DataType::Int64),
                BinaryOp::Add,
                lit(1_i64),
            ),
        )],
        else_expr: Some(Box::new(binary(
            col_typed(None, "v", DataType::Int64),
            BinaryOp::Sub,
            lit(1_i64),
        ))),
        data_type: DataType::Int64,
    };
    let plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("t", in_schema.as_ref().clone()),
            }),
            predicate: pred,
        }),
        exprs: vec![col_typed(None, "k", DataType::Int64), adj],
        schema: out_schema,
    };

    let config = single_driver_config();
    let ctx = ExecutionContext::local(&config, &catalog);
    let total_rows = n_batches * rows_per_batch;
    bencher
        .counter(ItemsCount::new(total_rows))
        .bench_local(|| {
            let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
            divan::black_box(out.iter().map(|b| b.active_rows()).sum::<usize>())
        });
}
