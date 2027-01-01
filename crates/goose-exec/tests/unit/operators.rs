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

mod asof_join;
mod distinct;
mod exchange;
mod expand;
mod filter;
mod hash_agg;
mod hash_join;
mod ordering;
mod project;
mod semi_filter;
mod sort;
mod subquery_join;
mod unnest;
mod window;
mod witness;

use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_exec::test_utils::operators::hash_join::take_with_null_sentinel;
use goose_exec::test_utils::operators::sort as op_sort;
use goose_exec::test_utils::operators::window as op_window;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue as S;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

pub(crate) fn scalar_batch(schema: Arc<Schema>, columns: &[&[S]]) -> RowVector {
    assert_eq!(schema.fields.len(), columns.len());
    let vectors = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(field, values)| Vector::from_scalars(&field.data_type, values).unwrap())
        .collect();
    RowVector::new(schema, vectors).unwrap()
}

fn batch(cols: Vec<(&str, DataType, Vec<S>)>) -> RowVector {
    let schema = Arc::new(Schema::new(
        cols.iter()
            .map(|(name, ty, _)| Field::new(*name, ty.clone(), true))
            .collect(),
    ));
    let values = cols
        .iter()
        .map(|(_, _, column)| column.as_slice())
        .collect::<Vec<_>>();
    scalar_batch(schema, &values)
}

#[test]
fn sentinel_gather_combines_dictionary_source_and_outer_nulls() {
    for val in [
        S::Boolean(true),
        S::Int32(-3),
        S::Int64(-4),
        S::Date32(-17),
        S::TimestampMicros(92),
        S::Float32(1.5),
        S::Float64(-3.5),
        S::Decimal128(-175, 18, 2),
        S::Utf8("out-of-line string".into()),
    ] {
        let dt = val.data_type();
        let null = S::Null(dt.clone());
        let source = Vector::from_scalars(&dt, &[null.clone(), val.clone()]).unwrap();
        let dict = Vector::Dictionary(DictionaryVector {
            values: Arc::new(source.to_flat()),
            indices: AlignedBuffer::from_slice(&[0, 1, u32::MAX]),
            nulls: Some(Bitmap::from_bools(&[true, true, false])),
        });
        for (v, rows, expected) in [
            (
                &source,
                vec![1, 0, u32::MAX],
                vec![val.clone(), null.clone(), null.clone()],
            ),
            (
                &dict,
                vec![2, u32::MAX, 1, 0],
                vec![null.clone(), null.clone(), val.clone(), null.clone()],
            ),
            (
                &Vector::new_constant(val.clone(), 2),
                vec![1, u32::MAX, 0],
                vec![val.clone(), null.clone(), val.clone()],
            ),
            (
                &Vector::new_null(dt.clone(), 0),
                vec![u32::MAX],
                vec![null.clone()],
            ),
        ] {
            let out = take_with_null_sentinel(v, &rows, &dt);
            assert_eq!(
                (0..out.len())
                    .map(|r| out.get_scalar(r))
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }
    let null = Vector::new_null(DataType::Null, 1);
    assert_eq!(
        take_with_null_sentinel(&null, &[u32::MAX, 0], &DataType::Null).data_type(),
        DataType::Null
    );
}

#[test]
fn packed_join_filters_and_mixed_probes_preserve_row_ids() {
    for wide in [false, true] {
        let ty = if wide {
            DataType::Int64
        } else {
            DataType::Int32
        };
        let key = if wide { S::Int64(-2) } else { S::Int32(-2) };
        let build = batch(vec![
            (
                "k",
                ty.clone(),
                vec![key.clone(), S::Null(ty.clone()), key.clone()],
            ),
            (
                "d",
                DataType::Date32,
                vec![S::Date32(4), S::Date32(4), S::Date32(4)],
            ),
            (
                "payload",
                DataType::Int64,
                vec![S::Int64(11), S::Int64(12), S::Int64(13)],
            ),
        ]);
        let table = HashJoinTable::build(
            vec![build.clone()],
            build.schema.clone(),
            &[col("k"), col("d")],
            JoinType::Inner,
            None,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        for (i, t) in [(0, &ty), (1, &DataType::Date32)] {
            let rf = table.build_runtime_filter_at(i, "p", t, 0.2).unwrap();
            assert!(rf.eval_on_vector(&build.columns[i], None).is_selected(0));
        }
        for probe_key in [key, S::Int32(-2), S::Float64(-2.), S::Decimal128(-20, 8, 1)] {
            let probe = batch(vec![
                ("a", probe_key.data_type(), vec![probe_key]),
                ("b", DataType::Date32, vec![S::Date32(4)]),
            ]);
            let schema = Arc::new(probe.schema.merge(&build.schema));
            let vals = table
                .probe(&probe, &[col("a"), col("b")], None, &schema, None)
                .unwrap()
                .unwrap();
            let mut result = (0..vals.num_rows)
                .map(|r| vals.columns[4].get_scalar(r))
                .collect::<Vec<_>>();
            result.sort();
            assert_eq!(result, [S::Int64(11), S::Int64(13)]);
            let with_residual = table
                .probe(
                    &probe,
                    &[col("a"), col("b")],
                    Some(&col("payload").gt(goose_ir::lit(11i64))),
                    &schema,
                    None,
                )
                .unwrap()
                .unwrap();
            assert_eq!(with_residual.num_rows, 1);
            assert_eq!(with_residual.columns[4].get_scalar(0), S::Int64(13));
        }
        let wrong = batch(vec![
            ("a", DataType::Int32, vec![S::Int32(-2)]),
            ("b", DataType::Int32, vec![S::Int32(4)]),
        ]);
        assert!(
            table
                .probe(
                    &wrong,
                    &[col("a"), col("b")],
                    None,
                    &Arc::new(wrong.schema.merge(&build.schema)),
                    None
                )
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn parallel_sort_matches_scalar_order_with_nulls_nans_and_ties() {
    let n = 24_399;
    let values = (0..n)
        .map(|i| match i % 11 {
            0 => S::Null(DataType::Float64),
            1 => S::Float64(f64::from_bits(0xfff8_0000_0000_0001)),
            2 => S::Float64(f64::NAN),
            3 => S::Float64(-0.0),
            _ => S::Float64((i % 57) as f64),
        })
        .collect();
    let b = batch(vec![
        ("f", DataType::Float64, values),
        (
            "k",
            DataType::Int32,
            (0..n).map(|i| S::Int32((i % 31) as i32)).collect(),
        ),
        (
            "id",
            DataType::Int64,
            (0..n).map(|i| S::Int64(i as i64)).collect(),
        ),
    ]);
    for (asc, nulls_first, keys) in [(true, false, 1), (false, true, 2), (true, true, 3)] {
        let specs = &[
            SortExpr::new(col("f"), asc, nulls_first),
            SortExpr::new(col("k"), false, false),
            SortExpr::new(col("id"), false, false),
        ][..keys];
        let mut expected = (0..n).collect::<Vec<_>>();
        expected.sort_by(|&i, &j| {
            for (k, spec) in specs.iter().enumerate() {
                let order = op_sort::compare_scalars_with_sort(
                    &b.columns[k].get_scalar(i),
                    &b.columns[k].get_scalar(j),
                    spec,
                );
                if !order.is_eq() {
                    return order;
                }
            }
            i.cmp(&j)
        });
        let parts = vec![b.slice(0, 151), b.slice(151, n - 151)];
        for range in [0..n, 17..39, n - 42..n - 4, n - 1..n + 10, n..n + 5] {
            let sorted = op_sort::sort_batches_parallel(
                parts.clone(),
                b.schema.clone(),
                specs,
                307,
                5,
                range.clone(),
            )
            .unwrap();
            let rows = sorted.iter().flat_map(|batch| {
                assert!(batch.num_rows <= 307);
                (0..batch.num_rows).map(|i| batch.columns[2].get_scalar(i))
            });
            let expected = &expected[range.start.min(n)..range.end.min(n)];
            assert!(rows.eq(expected.iter().map(|&i| S::Int64(i as i64))));
        }
    }
}

#[test]
fn window_shards_keep_selected_deferred_payloads_aligned() {
    let n = 28_003;
    let b = batch(vec![
        (
            "g",
            DataType::Int32,
            (0..n).map(|i| S::Int32((i % 41) as i32)).collect(),
        ),
        (
            "key",
            DataType::Int64,
            (0..n).map(|i| S::Int64(i as i64)).collect(),
        ),
        (
            "payload",
            DataType::Int64,
            (0..n).map(|i| S::Int64(7 * i as i64)).collect(),
        ),
    ]);
    let b = RowVector::new(Arc::new(b.schema.with_global_ids()), b.columns.clone())
        .unwrap()
        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(
            &(0..n).map(|i| i % 5 != 0).collect::<Vec<_>>(),
        )));
    let batches: Vec<_> = (0..n)
        .step_by(501)
        .map(|i| b.slice(i, 501.min(n - i)))
        .collect();
    let g_col = goose_ir::col_ref(b.schema.field(0));
    let key_col = goose_ir::col_ref(b.schema.field(1));
    for partitioned in [true, false] {
        let rank = WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: if partitioned {
                vec![g_col.clone()]
            } else {
                vec![]
            },
            order_by: vec![SortExpr::new(key_col.clone(), false, true)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        };
        let sum = WindowExpr {
            func: WindowFunc::Sum,
            args: vec![key_col.clone()],
            ..rank.clone()
        };
        let windows = [rank, sum];
        for limit in [Some(3), None] {
            let schema =
                WindowExpr::stage_schema(&windows, &["rn", "total"], limit, &b.schema).unwrap();
            let out = op_window::execute_batches(
                &batches,
                &b.schema,
                &windows,
                limit,
                &schema,
                &ExecutionConfig::default()
                    .with_num_drivers(4)
                    .with_batch_size(97),
            )
            .unwrap();
            let mut expected = std::collections::BTreeMap::new();
            let mut ranks = [0i64; 41];
            let mut totals = [0i64; 41];
            for i in (0..n).rev().filter(|i| i % 5 != 0) {
                let g = if partitioned { i % 41 } else { 0 };
                ranks[g] += 1;
                totals[g] += i as i64;
                if limit.is_none_or(|k| ranks[g] <= k as i64) {
                    expected.insert(i as i64, (ranks[g], totals[g]));
                }
            }
            for b in out {
                assert!(b.num_rows <= 97);
                for r in 0..b.num_rows {
                    let S::Int64(k) = b.columns[1].get_scalar(r) else {
                        panic!()
                    };
                    let (rank, total) = expected.remove(&k).unwrap();
                    assert_eq!(b.columns[2].get_scalar(r), S::Int64(7 * k));
                    assert_eq!(b.columns[3].get_scalar(r), S::Int64(rank));
                    assert_eq!(b.columns[4].get_scalar(r), S::Int64(total));
                }
            }
            assert!(expected.is_empty());
        }
    }
}

#[test]
fn right_join_parallel_gather_keeps_sparse_unmatched_rows_and_projection() {
    let n = 131_113;
    let b = batch(vec![
        (
            "k",
            DataType::Int32,
            (0..n).map(|i| S::Int32(i as i32)).collect(),
        ),
        (
            "v",
            DataType::Decimal(12, 1),
            (0..n)
                .map(|i| {
                    if i % 7 == 0 {
                        S::Null(DataType::Decimal(12, 1))
                    } else {
                        S::Decimal128(i as i128, 12, 1)
                    }
                })
                .collect(),
        ),
    ]);
    let table = HashJoinTable::build(
        vec![b.slice(0, n / 2), b.slice(n / 2, n - n / 2)],
        b.schema.clone(),
        &[col("k")],
        JoinType::Right,
        Some(&[1]),
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let survivors = [0, 2159, 32769, n - 1];
    for (i, matched) in table.matched_build.iter().enumerate() {
        matched.store(
            !survivors.contains(&i),
            std::sync::atomic::Ordering::Relaxed,
        );
    }
    let output = Arc::new(Schema::new(vec![
        b.schema.field(0).clone(),
        b.schema.field(1).clone(),
    ]));
    let mut batches = Vec::new();
    table
        .for_each_unmatched_right(
            &b.schema,
            &output,
            Some(&(vec![0], vec![1])),
            257,
            || Ok(()),
            |batch| {
                batches.push(batch);
                Ok(())
            },
        )
        .unwrap();
    let expected = survivors
        .into_iter()
        .map(|i| vec![S::Null(DataType::Int32), b.columns[1].get_scalar(i)])
        .collect::<Vec<_>>();
    let actual = batches
        .into_iter()
        .flat_map(|b| {
            assert!(b.num_rows <= 257);
            (0..b.num_rows).map(|r| b.get_row(r)).collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    assert_eq!(actual, expected);

    // Stopping the downstream consumer must not allocate the whole unmatched tail.
    for matched in &table.matched_build {
        matched.store(false, std::sync::atomic::Ordering::Relaxed);
    }
    let before = table.metrics.snapshot().rows_out;
    let err = table
        .for_each_unmatched_right(
            &b.schema,
            &output,
            Some(&(vec![0], vec![1])),
            257,
            || Ok(()),
            |_| Err(goose_exec::error::ExecError::cancelled("downstream closed").into()),
        )
        .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Cancelled);
    let gathered = table.metrics.snapshot().rows_out - before;
    assert!((257..n as u64).contains(&gathered));
}

#[test]
fn runtime_unique_join_fd_defers_and_reconstructs_and_falls_back_on_duplicates() {
    use std::collections::HashMap;

    use goose_ir::count_star;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    let fact = batch(vec![
        (
            "fk",
            DataType::Int32,
            [1, 1, 2, 2, 2, 3].map(S::Int32).to_vec(),
        ),
        (
            "d",
            DataType::Int32,
            [10, 10, 10, 20, 20, 10].map(S::Int32).to_vec(),
        ),
    ]);
    let unique_dim = batch(vec![
        ("pk", DataType::Int32, [1, 2, 3].map(S::Int32).to_vec()),
        (
            "label",
            DataType::Utf8,
            vec![
                S::Utf8("alpha_long_payload_1".into()),
                S::Utf8("beta_long_payload_2".into()),
                S::Utf8("gamma_long_payload_3".into()),
            ],
        ),
    ]);
    let dup_dim = batch(vec![
        ("pk", DataType::Int32, [1, 1, 2].map(S::Int32).to_vec()),
        (
            "label",
            DataType::Utf8,
            vec![
                S::Utf8("first_label_for_1".into()),
                S::Utf8("second_label_for_1".into()),
                S::Utf8("only_label_for_2".into()),
            ],
        ),
    ]);

    let run = |dim: RowVector, project_only_pk: bool| -> Vec<Vec<S>> {
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "fact".into(),
            Arc::new(MemoryTableSource::new(
                "fact",
                (*fact.schema).clone(),
                vec![fact.clone()],
            )),
        );
        catalog.insert(
            "dim".into(),
            Arc::new(MemoryTableSource::new(
                "dim",
                (*dim.schema).clone(),
                vec![dim.clone()],
            )),
        );
        let join_schema = fact.schema.merge(&dim.schema);
        let join = goose_exec::PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(goose_exec::PhysicalPlan::Scan {
                spec: goose_ir::TableScanSpec::new("fact", (*fact.schema).clone()),
            }),
            right: Box::new(goose_exec::PhysicalPlan::Scan {
                spec: goose_ir::TableScanSpec::new("dim", (*dim.schema).clone()),
            }),
            join_type: JoinType::Inner,
            on: vec![(col("fk"), col("pk"))],
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: Some((vec![1], vec![0, 1])),
            schema: Schema::new(vec![
                join_schema.field(1).clone(),
                join_schema.field(2).clone(),
                join_schema.field(3).clone(),
            ]),
        };
        let agg_schema = Schema::new(vec![
            Field::new("label", DataType::Utf8, true),
            Field::new("pk", DataType::Int32, true),
            Field::new("d", DataType::Int32, true),
            Field::new("cnt", DataType::Int64, false),
        ]);
        let agg = goose_exec::PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(join),
            group_exprs: vec![col("label"), col("pk"), col("d")],
            aggr_exprs: vec![count_star()],
            mode: goose_exec::test_utils::operators::hash_agg::HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: agg_schema,
        };
        let plan = if project_only_pk {
            goose_exec::PhysicalPlan::Project {
                input: Box::new(agg),
                exprs: vec![col("pk"), col("cnt")],
                schema: Schema::new(vec![
                    Field::new("pk", DataType::Int32, true),
                    Field::new("cnt", DataType::Int64, false),
                ]),
            }
        } else {
            agg
        };
        let config = ExecutionConfig::default().with_num_drivers(2);
        let ctx = goose_exec::engine::ExecutionContext::local(&config, &catalog);
        let (batches, _) = goose_exec::engine::execute_physical_plan(&plan, &ctx).unwrap();
        let mut rows: Vec<Vec<S>> = batches
            .into_iter()
            .flat_map(|b| {
                let c = b.compact();
                (0..c.num_rows).map(|r| c.get_row(r)).collect::<Vec<_>>()
            })
            .collect();
        rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        rows
    };

    // 1. Unique dim with label projected: FD deferral reconstructs exact labels.
    assert_eq!(
        run(unique_dim.clone(), false),
        vec![
            vec![
                S::Utf8("alpha_long_payload_1".into()),
                S::Int32(1),
                S::Int32(10),
                S::Int64(2),
            ],
            vec![
                S::Utf8("beta_long_payload_2".into()),
                S::Int32(2),
                S::Int32(10),
                S::Int64(1),
            ],
            vec![
                S::Utf8("beta_long_payload_2".into()),
                S::Int32(2),
                S::Int32(20),
                S::Int64(2),
            ],
            vec![
                S::Utf8("gamma_long_payload_3".into()),
                S::Int32(3),
                S::Int32(10),
                S::Int64(1),
            ],
        ]
    );
    // 2. Unique dim with label pruned by parent Project: still preserves exact groups & counts.
    assert_eq!(
        run(unique_dim, true),
        vec![
            vec![S::Int32(1), S::Int64(2)],
            vec![S::Int32(2), S::Int64(1)],
            vec![S::Int32(2), S::Int64(2)],
            vec![S::Int32(3), S::Int64(1)],
        ]
    );
    // 3. Duplicate dim keys must NOT defer FD: both labels for pk=1 remain separate groups.
    assert_eq!(
        run(dup_dim, false),
        vec![
            vec![
                S::Utf8("first_label_for_1".into()),
                S::Int32(1),
                S::Int32(10),
                S::Int64(2),
            ],
            vec![
                S::Utf8("only_label_for_2".into()),
                S::Int32(2),
                S::Int32(10),
                S::Int64(1),
            ],
            vec![
                S::Utf8("only_label_for_2".into()),
                S::Int32(2),
                S::Int32(20),
                S::Int64(2),
            ],
            vec![
                S::Utf8("second_label_for_1".into()),
                S::Int32(1),
                S::Int32(10),
                S::Int64(2),
            ],
        ]
    );
}

#[test]
fn unique_final_agg_passthrough_bypasses_when_unique_and_falls_back_on_duplicates() {
    use std::collections::HashMap;

    use goose_exec::ExecutionConfig;
    use goose_exec::PhysicalPlan;
    use goose_exec::test_utils::operators::hash_agg::HashAggMode;
    use goose_ir::AggFunc;
    use goose_ir::Expr;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    let fact_schema = Schema::new(vec![
        Field::new("fk", DataType::Int64, true),
        Field::new("yr", DataType::Int32, false),
        Field::new("amt", DataType::Float64, true),
    ])
    .with_global_ids();
    let fk_col = goose_ir::col_ref(fact_schema.field(0));
    let yr_col = goose_ir::col_ref(fact_schema.field(1));
    let amt_col = goose_ir::col_ref(fact_schema.field(2));
    let fact_batch = batch(vec![
        (
            "fk",
            DataType::Int64,
            vec![
                S::Int64(1),
                S::Int64(1),
                S::Int64(2),
                S::Int64(3),
                S::Null(DataType::Int64),
            ],
        ),
        (
            "yr",
            DataType::Int32,
            vec![
                S::Int32(2001),
                S::Int32(2001),
                S::Int32(2001),
                S::Int32(2002),
                S::Int32(2001),
            ],
        ),
        (
            "amt",
            DataType::Float64,
            vec![
                S::Float64(10.0),
                S::Float64(20.0),
                S::Float64(5.0),
                S::Float64(7.0),
                S::Float64(99.0),
            ],
        ),
    ]);

    let run = |dim_ids: Vec<S>, include_sk_in_final: bool| -> (Vec<Vec<S>>, String) {
        let dim_schema = Schema::new(vec![
            Field::new("sk", DataType::Int64, false),
            Field::new("cid", DataType::Utf8, true),
        ])
        .with_global_ids();
        let sk_col = goose_ir::col_ref(dim_schema.field(0));
        let cid_col = goose_ir::col_ref(dim_schema.field(1));
        let dim_batch = batch(vec![
            (
                "sk",
                DataType::Int64,
                vec![S::Int64(1), S::Int64(2), S::Int64(3)],
            ),
            ("cid", DataType::Utf8, dim_ids),
        ]);
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "fact".into(),
            Arc::new(MemoryTableSource::new(
                "fact",
                fact_schema.clone(),
                vec![fact_batch.clone()],
            )),
        );
        catalog.insert(
            "dim".into(),
            Arc::new(MemoryTableSource::new(
                "dim",
                dim_schema.clone(),
                vec![dim_batch],
            )),
        );
        let avg_expr = Expr::Aggregate {
            func: AggFunc::Avg,
            args: vec![amt_col.clone()],

            order_by: Vec::new(),
            distinct: false,
            filter: None,
            data_type: DataType::Float64,
            ignore_nulls: false,
            limit: None,
        };
        let partial_schema = Schema::new(vec![
            fact_schema.field(0).clone(),
            fact_schema.field(1).clone(),
            Field::new("__avg_sum_0", DataType::Float64, true).with_id(goose_ir::next_column_id()),
            Field::new("__avg_cnt_0", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]);
        let avg_sum_col = goose_ir::col_ref(partial_schema.field(2));
        let avg_cnt_col = goose_ir::col_ref(partial_schema.field(3));
        let partial = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("fact", fact_schema.clone()),
            }),
            group_exprs: vec![fk_col.clone(), yr_col.clone()],
            aggr_exprs: vec![avg_expr.clone()],
            mode: HashAggMode::Partial,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: partial_schema.clone(),
        };
        let join_schema = partial_schema.merge(&dim_schema);
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(partial),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim", dim_schema),
            }),
            join_type: JoinType::Inner,
            on: vec![(fk_col.clone(), sk_col.clone())],
            filter: None,
            schema: join_schema,
            null_equals_null: Vec::new(),
            output_projection: None,
        };
        // Keep two copies of a partial key here, then drop the first one. Both
        // copies retain its provenance through a verified unique build.
        let (join, yr_out_col) = if include_sk_in_final {
            let mut schema = join.schema();
            let mut exprs: Vec<_> = schema.fields.iter().map(goose_ir::col_ref).collect();
            exprs.push(yr_col.clone());
            let year_again_field = Field::new("year_again", DataType::Int32, false)
                .with_id(goose_ir::next_column_id());
            let year_again_col = goose_ir::col_ref(&year_again_field);
            schema.fields.push(year_again_field);
            (
                PhysicalPlan::Project {
                    input: Box::new(join),
                    exprs,
                    schema,
                },
                year_again_col,
            )
        } else {
            (join, yr_col.clone())
        };
        let (proj_exprs, proj_schema, final_groups, final_schema) = if include_sk_in_final {
            let ps = Schema::new(vec![
                Field::new("sk", DataType::Int64, false),
                Field::new("cid", DataType::Utf8, true),
                Field::new("yr", DataType::Int32, false),
                Field::new("__avg_sum_0", DataType::Float64, true),
                Field::new("__avg_cnt_0", DataType::Int64, false),
            ])
            .with_global_ids();
            let fg = vec![
                goose_ir::col_ref(ps.field(0)),
                goose_ir::col_ref(ps.field(1)),
                goose_ir::col_ref(ps.field(2)),
            ];
            let fs = Schema::new(vec![
                ps.field(0).clone(),
                ps.field(1).clone(),
                ps.field(2).clone(),
                Field::new("avg_amt", DataType::Float64, true).with_id(goose_ir::next_column_id()),
            ]);
            (
                vec![sk_col, cid_col, yr_out_col, avg_sum_col, avg_cnt_col],
                ps,
                fg,
                fs,
            )
        } else {
            let ps = Schema::new(vec![
                Field::new("cid", DataType::Utf8, true),
                Field::new("yr", DataType::Int32, false),
                Field::new("__avg_sum_0", DataType::Float64, true),
                Field::new("__avg_cnt_0", DataType::Int64, false),
            ])
            .with_global_ids();
            let fg = vec![
                goose_ir::col_ref(ps.field(0)),
                goose_ir::col_ref(ps.field(1)),
            ];
            let fs = Schema::new(vec![
                ps.field(0).clone(),
                ps.field(1).clone(),
                Field::new("avg_amt", DataType::Float64, true).with_id(goose_ir::next_column_id()),
            ]);
            (
                vec![cid_col, yr_out_col, avg_sum_col, avg_cnt_col],
                ps,
                fg,
                fs,
            )
        };
        let proj = PhysicalPlan::Project {
            input: Box::new(join),
            exprs: proj_exprs,
            schema: proj_schema,
        };
        let mut plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(proj),
            group_exprs: final_groups,
            aggr_exprs: vec![avg_expr],
            mode: HashAggMode::Final,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: final_schema,
        };
        goose_exec::planner::grouping::prepare(&mut plan, &catalog);
        let cfg = ExecutionConfig::default().with_num_drivers(2);
        let ctx = goose_exec::engine::ExecutionContext::local(&cfg, &catalog);
        let (batches, profile) = goose_exec::engine::execute_physical_plan(&plan, &ctx).unwrap();
        let mut rows: Vec<Vec<S>> = batches
            .into_iter()
            .flat_map(|b| {
                let c = b.compact();
                (0..c.num_rows).map(|r| c.get_row(r)).collect::<Vec<_>>()
            })
            .collect();
        rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        (rows, profile.format_tree())
    };

    // The build payload happens to be unique, but only the join key proves uniqueness.
    let (rows, tree) = run(
        vec![
            S::Utf8("C1".into()),
            S::Utf8("C2".into()),
            S::Utf8("C3".into()),
        ],
        false,
    );
    assert!(!tree.contains("unique-passthrough"), "{tree}");
    assert_eq!(
        rows,
        vec![
            vec![S::Utf8("C1".into()), S::Int32(2001), S::Float64(15.0)],
            vec![S::Utf8("C2".into()), S::Int32(2001), S::Float64(5.0)],
            vec![S::Utf8("C3".into()), S::Int32(2002), S::Float64(7.0)],
        ]
    );

    // 2. Build key `sk` directly in final groups (Q39 shape) even with duplicate `cid`: bypasses!
    let (rows, tree) = run(
        vec![
            S::Utf8("DUP".into()),
            S::Utf8("DUP".into()),
            S::Utf8("C3".into()),
        ],
        true,
    );
    assert!(tree.contains("unique-passthrough"), "{tree}");
    assert_eq!(rows.len(), 3);

    // 3. Duplicate `cid` without `sk` in final groups: MUST NOT bypass; collapses sk=1 & sk=2!
    let (rows, tree) = run(
        vec![
            S::Utf8("DUP".into()),
            S::Utf8("DUP".into()),
            S::Utf8("C3".into()),
        ],
        false,
    );
    assert!(!tree.contains("unique-passthrough"), "{tree}");
    assert_eq!(
        rows,
        vec![
            vec![S::Utf8("C3".into()), S::Int32(2002), S::Float64(7.0)],
            vec![
                S::Utf8("DUP".into()),
                S::Int32(2001),
                S::Float64(35.0 / 3.0)
            ],
        ]
    );

    // 4. Two NULL `cid` values without `sk`: MUST NOT bypass (NULL = NULL in GROUP BY)!
    let (rows, tree) = run(
        vec![
            S::Null(DataType::Utf8),
            S::Null(DataType::Utf8),
            S::Utf8("C3".into()),
        ],
        false,
    );
    assert!(!tree.contains("unique-passthrough"), "{tree}");
    assert_eq!(rows.len(), 2);
}

#[test]
fn merge_join_limit_never_evaluates_later_residual_errors() {
    use goose_exec::ExecutionContext;
    use goose_exec::PhysicalPlan;
    use goose_exec::execute_physical_plan;
    use goose_ir::BinaryOp;
    use goose_ir::binary;
    use goose_ir::col_ref;
    use goose_ir::lit;

    let side = |name: &str| {
        let schema = Schema::new(vec![Field::new(name, DataType::Int64, false)]).with_global_ids();
        let key = col_ref(schema.field(0));
        let plan = PhysicalPlan::Sort {
            input: Box::new(PhysicalPlan::Values {
                schema: schema.clone(),
                rows: vec![vec![S::Int64(0)], vec![S::Int64(1)]],
            }),
            exprs: vec![SortExpr::new(key.clone(), false, false)],
        };
        (Box::new(plan), schema, key)
    };
    let (left, l, a) = side("a");
    let (right, r, b) = side("b");
    let join = PhysicalPlan::HashJoin {
        left,
        right,
        build_side: Default::default(),
        join_type: JoinType::Inner,
        on: vec![(a.clone(), b)],
        null_equals_null: vec![false],
        filter: Some(binary(lit(1_i64), BinaryOp::IntDiv, a).gt(lit(0_i64))),
        schema: l.merge(&r),
        output_projection: None,
    };
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(1);
    let catalog = Default::default();
    let ctx = ExecutionContext::local(&cfg, &catalog);
    assert_eq!(
        execute_physical_plan(&join, &ctx).unwrap_err().code,
        goose_ir::ErrorCode::DivisionByZero
    );
    let limit = PhysicalPlan::Limit {
        input: Box::new(join),
        skip: 0,
        fetch: Some(1),
    };
    let (out, profile) = execute_physical_plan(&limit, &ctx).unwrap();
    assert!(profile.format_tree().contains("SortMergeJoinExec"));
    assert_eq!(out[0].get_row(0), [S::Int64(1), S::Int64(1)]);
}
