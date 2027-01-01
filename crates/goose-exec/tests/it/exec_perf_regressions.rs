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
use goose_exec::ExecutionProfileNode;
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
use goose_exec::OperatorMetrics;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::count_star;
use goose_vector::AlignedBuffer;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::Vector;

fn col_ref(field: &Field) -> Expr {
    Expr::Column {
        id: field
            .id
            .bound()
            .expect("schema field must have global column id"),
        qualifier: None,
        name: field.name.clone(),
        data_type: field.data_type.clone(),
    }
}

fn profile_has_text(node: &ExecutionProfileNode, needle: &str) -> bool {
    if node.operator.contains(needle) {
        return true;
    }
    node.children.iter().any(|c| profile_has_text(c, needle))
}

fn collect_sorted_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for batch in batches {
        for r in 0..batch.num_rows {
            rows.push(batch.get_row(r));
        }
    }
    rows.sort();
    rows
}

#[test]
fn hash_join_preserves_dict_utf8_and_skips_narrow_fixed_tuple_store() {
    // 1. Narrow build (> 16,384 rows, 3 cols) with Dictionary(Utf8) columns (Q16 pattern): must
    //    stay columnar so `concat_column_fast` preserves Dictionary(Utf8).
    let part_schema = Arc::new(Schema::new(vec![
        Field::new("p_partkey", DataType::Int64, false),
        Field::new("p_brand", DataType::Utf8, false),
        Field::new("p_type", DataType::Utf8, false),
        Field::new("p_size", DataType::Int32, false),
    ]));
    let brand_vals = Vector::from_scalars(
        &DataType::Utf8,
        &(0..20)
            .map(|i| ScalarValue::Utf8(format!("Brand#{i:02}")))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let type_vals = Vector::from_scalars(
        &DataType::Utf8,
        &(0..40)
            .map(|i| ScalarValue::Utf8(format!("STANDARD_POLISHED_TYPE_{i:02}")))
            .collect::<Vec<_>>(),
    )
    .unwrap();

    let mut batches = Vec::new();
    for b in 0..8usize {
        let n = 2_560usize;
        let mut keys = Vec::with_capacity(n);
        let mut b_idx = MutableBuffer::<u32>::with_capacity(n);
        let mut t_idx = MutableBuffer::<u32>::with_capacity(n);
        let mut sizes = Vec::with_capacity(n);
        for r in 0..n {
            let g = b * n + r;
            keys.push(g as i64);
            b_idx.push((g % 20) as u32);
            t_idx.push((g % 40) as u32);
            sizes.push((g % 50) as i32);
        }
        batches.push(
            RowVector::new(
                Arc::clone(&part_schema),
                vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&keys),
                        nulls: None,
                    }),
                    Vector::from_dictionary(b_idx.freeze(), brand_vals.clone(), None).unwrap(),
                    Vector::from_dictionary(t_idx.freeze(), type_vals.clone(), None).unwrap(),
                    Vector::Flat(FlatVector::Int32 {
                        values: AlignedBuffer::from_slice(&sizes),
                        nulls: None,
                    }),
                ],
            )
            .unwrap(),
        );
    }

    let fast_paths = goose_exec::FastPathSwitches::default();
    let table = HashJoinTable::build_with_spec(
        batches,
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: Arc::clone(&part_schema),
            build_key_exprs: &[col("p_partkey")],
            join_type: JoinType::Inner,
            right_output_indices: Some(&[1, 2, 3]),
            metrics: OperatorMetrics::new_arc(),
            drivers: 4,
            memory_pool: Some(MemoryPool::new(64 * 1024 * 1024)),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    assert!(
        !table.uses_tuple_store(),
        "narrow Dictionary(Utf8) build (> 16,384 rows) must stay columnar to preserve dictionary encoding"
    );

    // 2. Pure narrow fixed-width build (> 16,384 rows, 3 cols, no varlen: Q03 orders pattern): must
    //    stay columnar rather than paying row pack/unpack overhead.
    let orders_schema = Arc::new(Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_orderdate", DataType::Date32, false),
        Field::new("o_shippriority", DataType::Int32, false),
    ]));
    let mut order_batches = Vec::new();
    for b in 0..8usize {
        let n = 2_560usize;
        let keys: Vec<i64> = (0..n).map(|r| (b * n + r) as i64).collect();
        let dates: Vec<i32> = (0..n).map(|r| 9000 + (r % 365) as i32).collect();
        let prio: Vec<i32> = vec![0; n];
        order_batches.push(
            RowVector::new(
                Arc::clone(&orders_schema),
                vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&keys),
                        nulls: None,
                    }),
                    Vector::Flat(FlatVector::Date32 {
                        values: AlignedBuffer::from_slice(&dates),
                        nulls: None,
                    }),
                    Vector::Flat(FlatVector::Int32 {
                        values: AlignedBuffer::from_slice(&prio),
                        nulls: None,
                    }),
                ],
            )
            .unwrap(),
        );
    }
    let orders_table = HashJoinTable::build_with_spec(
        order_batches,
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: Arc::clone(&orders_schema),
            build_key_exprs: &[col("o_orderkey")],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 4,
            memory_pool: Some(MemoryPool::new(64 * 1024 * 1024)),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    assert!(
        !orders_table.uses_tuple_store(),
        "pure narrow 3-col fixed-width build must keep columnar parallel concat"
    );

    // 3. Narrow plain Utf8 payload (<= 3 cols, <= 65,536 rows) stays columnar so build-side
    //    dictionary encoding and direct columnar gather stay active; wide plain Utf8 payload (>= 4
    //    cols, > 16,384 rows) uses TupleContainer.
    let plain_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ]));
    let mut plain_batches = Vec::new();
    for b in 0..8usize {
        let n = 2_560usize;
        let keys: Vec<i64> = (0..n).map(|r| (b * n + r) as i64).collect();
        let vals: Vec<ScalarValue> = (0..n)
            .map(|r| ScalarValue::Utf8(format!("plain_varlen_payload_row_{b}_{r:05}")))
            .collect();
        plain_batches.push(
            RowVector::new(
                Arc::clone(&plain_schema),
                vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&keys),
                        nulls: None,
                    }),
                    Vector::from_scalars(&DataType::Utf8, &vals).unwrap(),
                ],
            )
            .unwrap(),
        );
    }
    let plain_table = HashJoinTable::build_with_spec(
        plain_batches,
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: Arc::clone(&plain_schema),
            build_key_exprs: &[col("k")],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 4,
            memory_pool: Some(MemoryPool::new(64 * 1024 * 1024)),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    assert!(
        !plain_table.uses_tuple_store(),
        "narrow plain varlen build (<= 3 cols, <= 65,536 rows) must stay columnar"
    );

    let wide_plain_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v1", DataType::Utf8, false),
        Field::new("v2", DataType::Utf8, false),
        Field::new("v3", DataType::Int64, false),
    ]));
    let mut wide_plain_batches = Vec::new();
    for b in 0..8usize {
        let n = 2_560usize;
        let keys: Vec<i64> = (0..n).map(|r| (b * n + r) as i64).collect();
        let vals1: Vec<ScalarValue> = (0..n)
            .map(|r| ScalarValue::Utf8(format!("wide_varlen_v1_{b}_{r:05}")))
            .collect();
        let vals2: Vec<ScalarValue> = (0..n)
            .map(|r| ScalarValue::Utf8(format!("wide_varlen_v2_{b}_{r:05}")))
            .collect();
        wide_plain_batches.push(
            RowVector::new(
                Arc::clone(&wide_plain_schema),
                vec![
                    Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&keys),
                        nulls: None,
                    }),
                    Vector::from_scalars(&DataType::Utf8, &vals1).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &vals2).unwrap(),
                    Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_slice(&keys),
                        nulls: None,
                    }),
                ],
            )
            .unwrap(),
        );
    }
    let wide_plain_table = HashJoinTable::build_with_spec(
        wide_plain_batches,
        goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
            build_schema: Arc::clone(&wide_plain_schema),
            build_key_exprs: &[col("k")],
            join_type: JoinType::Inner,
            right_output_indices: None,
            metrics: OperatorMetrics::new_arc(),
            drivers: 4,
            memory_pool: Some(MemoryPool::new(64 * 1024 * 1024)),
            null_equals_null: &[false],
            fast_paths: &fast_paths,
        },
        None,
    )
    .unwrap();
    assert!(
        wide_plain_table.uses_tuple_store(),
        "wide plain varlen build (>= 4 cols, > 16,384 rows) must use TupleContainer"
    );
}

#[test]
fn q01_fused_decimal_skips_dynamic_dict_perfect_hash_and_matches_oracle() {
    let schema = Schema::new(vec![
        Field::new("l_returnflag", DataType::Utf8, false),
        Field::new("l_linestatus", DataType::Utf8, false),
        Field::new("l_extendedprice", DataType::Decimal(15, 2), false),
        Field::new("l_discount", DataType::Decimal(15, 2), false),
        Field::new("l_shipdate", DataType::Int32, false),
    ])
    .with_global_ids();

    let rf_vals = Vector::from_scalars(
        &DataType::Utf8,
        &["A", "N", "R"]
            .into_iter()
            .map(|s| ScalarValue::Utf8(s.to_owned()))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let ls_vals = Vector::from_scalars(
        &DataType::Utf8,
        &["F", "O"]
            .into_iter()
            .map(|s| ScalarValue::Utf8(s.to_owned()))
            .collect::<Vec<_>>(),
    )
    .unwrap();

    let mut dict_batches = Vec::new();
    let mut flat_batches = Vec::new();
    for b in 0..6usize {
        let n = 1_024usize;
        let mut rf_idx = MutableBuffer::<u32>::with_capacity(n);
        let mut ls_idx = MutableBuffer::<u32>::with_capacity(n);
        let mut prices = Vec::with_capacity(n);
        let mut discs = Vec::with_capacity(n);
        let mut dates = Vec::with_capacity(n);
        for r in 0..n {
            let g = b * n + r;
            rf_idx.push((g % 3) as u32);
            ls_idx.push(((g / 3) % 2) as u32);
            prices.push(ScalarValue::Decimal128(
                ((g % 5000) as i128 + 1) * 100,
                15,
                2,
            ));
            discs.push(ScalarValue::Decimal128((g % 11) as i128, 15, 2));
            dates.push((g % 10) as i32);
        }
        let rf_dict = Vector::from_dictionary(rf_idx.freeze(), rf_vals.clone(), None).unwrap();
        let ls_dict = Vector::from_dictionary(ls_idx.freeze(), ls_vals.clone(), None).unwrap();
        let rf_flat = Vector::Flat(rf_dict.to_flat());
        let ls_flat = Vector::Flat(ls_dict.to_flat());
        let p_vec = Vector::from_scalars(&DataType::Decimal(15, 2), &prices).unwrap();
        let d_vec = Vector::from_scalars(&DataType::Decimal(15, 2), &discs).unwrap();
        let s_vec = Vector::Flat(FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&dates),
            nulls: None,
        });
        dict_batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    rf_dict,
                    ls_dict,
                    p_vec.clone(),
                    d_vec.clone(),
                    s_vec.clone(),
                ],
            )
            .unwrap(),
        );
        flat_batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![rf_flat, ls_flat, p_vec, d_vec, s_vec],
            )
            .unwrap(),
        );
    }

    let disc_price = Expr::BinaryExpr {
        left: Box::new(col_ref(schema.field(2))),
        op: BinaryOp::Mul,
        right: Box::new(Expr::BinaryExpr {
            left: Box::new(Expr::Literal(ScalarValue::Decimal128(100, 15, 2))),
            op: BinaryOp::Sub,
            right: Box::new(col_ref(schema.field(3))),
            data_type: DataType::Decimal(15, 2),
        }),
        data_type: DataType::Decimal(31, 4),
    };
    let out_schema = Schema::new(vec![
        schema.field(0).clone(),
        schema.field(1).clone(),
        Field::new("cnt", DataType::Int64, false),
        Field::new("sum_disc_price", DataType::Decimal(38, 4), true),
    ]);
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("q01_t", schema.clone()),
            }),
            predicate: Expr::BinaryExpr {
                left: Box::new(col_ref(schema.field(4))),
                op: BinaryOp::LtEq,
                right: Box::new(Expr::Literal(ScalarValue::Int32(8))),
                data_type: DataType::Boolean,
            },
        }),
        group_exprs: vec![col_ref(schema.field(0)), col_ref(schema.field(1))],
        aggr_exprs: vec![
            count_star(),
            Expr::Aggregate {
                func: AggFunc::Sum,
                args: vec![disc_price],
                order_by: vec![],
                distinct: false,
                filter: None,
                data_type: DataType::Decimal(38, 4),
                ignore_nulls: false,
                limit: None,
            },
        ],
        mode: HashAggMode::Single,
        schema: out_schema,
    };

    let dict_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "q01_t".to_owned(),
        Arc::new(MemoryTableSource::new(
            "q01_t",
            schema.clone(),
            dict_batches,
        )) as Arc<dyn TableSource>,
    )]);
    let flat_cat: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        "q01_t".to_owned(),
        Arc::new(MemoryTableSource::new("q01_t", schema, flat_batches)) as Arc<dyn TableSource>,
    )]);

    let cfg = ExecutionConfig::default().with_num_drivers(4);
    let (dict_out, dict_prof) =
        execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &dict_cat)).unwrap();
    let (flat_out, _) =
        execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &flat_cat)).unwrap();

    let root = dict_prof.root.as_ref().expect("expected execution profile");
    assert!(
        !profile_has_text(root, "[perfect_hash]"),
        "grouped fused-decimal Q01 pattern must not be preempted by dynamic [perfect_hash], got: {}",
        root.operator
    );
    assert_eq!(
        collect_sorted_rows(&dict_out),
        collect_sorted_rows(&flat_out)
    );
}
