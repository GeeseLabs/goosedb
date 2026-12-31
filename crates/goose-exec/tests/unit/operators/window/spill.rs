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

mod spill_tests {
    use std::sync::Arc;

    use goose_exec::config::ExecutionConfig;
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::memory_pool::MemoryReservation;
    use goose_exec::metrics::OperatorMetrics;
    use goose_exec::pool::MorselThreadPool;
    use goose_exec::test_utils::ext::MorselThreadPoolTestExt;
    use goose_exec::test_utils::operators::exchange::PreparedValue;
    use goose_exec::test_utils::operators::filter::FilterOp;
    use goose_exec::test_utils::operators::window::execute_batches;
    use goose_exec::test_utils::operators::window::spill::RunWriter;
    use goose_exec::test_utils::operators::window::spill::ValueCursor;
    use goose_exec::test_utils::operators::window::spill::WindowPartitionWriters;
    use goose_exec::test_utils::operators::window::spill::input_allocations;
    use goose_exec::test_utils::operators::window::spill::materialize_rows;
    use goose_exec::test_utils::operators::window::spill::sort_spill_reader_streaming;
    use goose_exec::test_utils::operators::window::spill::*;
    use goose_exec::test_utils::spill_buffer::BatchStream;
    use goose_exec::test_utils::spill_buffer::SpillableBatchBuffer;
    use goose_exec::test_utils::spill_buffer::charge_batch;
    use goose_ir::DataType;
    use goose_ir::ErrorCode;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::FrameBound as Bound;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::SortExpr;
    use goose_ir::WindowExpr;

    fn run_window_stage(
        input: BatchStream,
        (input_schema, schema): (Arc<Schema>, Arc<Schema>),
        (exprs, limit): (&[WindowExpr], Option<usize>),
        config: &ExecutionConfig,
        (pool, runtime): (
            Option<Arc<MemoryPool>>,
            Option<Arc<dyn goose_vector::SpillRuntime>>,
        ),
        (metrics, post_filter): (Arc<OperatorMetrics>, Option<&FilterOp>),
    ) -> exn::Result<BatchStream, goose_exec::ExecError> {
        let ok = || Ok(());
        WindowStage {
            input_schema,
            exprs,
            limit,
            schema,
            config,
            pool,
            runtime,
            metrics,
            post_filter,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &ok,
        }
        .execute(input)
    }
    use goose_ir::WindowFrame;
    use goose_ir::WindowFunc;
    use goose_ir::col;
    use goose_ir::hash::TableSet;
    use goose_ir::lit;
    use goose_vector::FlatVector;
    use goose_vector::IoError;
    use goose_vector::RowVector;
    use goose_vector::SpillFileWriter;
    use goose_vector::SpillRuntime;
    use goose_vector::Vector;
    use parking_lot::Mutex;

    #[test]
    fn spill_gathers_mixed_and_uniform_strings_without_retaining_unselected_values() {
        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let long = ScalarValue::Utf8("a moderately long partition key".into());
        let short = ScalarValue::Utf8("a".into());
        let same_prefix = ScalarValue::Utf8("a moderately long DIFFerent key".into());
        let null = ScalarValue::Null(DataType::Utf8);
        let values = [
            long.clone(),
            short.clone(),
            same_prefix.clone(),
            null.clone(),
            long.clone(),
            ScalarValue::Utf8("unused".repeat(65536)),
        ];
        let source = RowVector::new(
            schema,
            vec![Vector::from_scalars(&DataType::Utf8, &values).unwrap()],
        )
        .unwrap();
        for (ids, expected, constant) in [
            (
                vec![4, 0, 4],
                vec![long.clone(), long.clone(), long.clone()],
                true,
            ),
            (vec![3, 3], vec![null.clone(), null.clone()], true),
            (
                vec![3, 1, 2, 0],
                vec![null, short, same_prefix, long],
                false,
            ),
        ] {
            let output = materialize_rows(&source, &ids).unwrap();
            assert_eq!(matches!(output.column(0), Vector::Constant(_)), constant);
            assert_eq!(
                (0..output.num_rows)
                    .map(|i| output.column(0).get_scalar(i))
                    .collect::<Vec<_>>(),
                expected
            );
            assert!(output.approx_memory_bytes() < source.approx_memory_bytes() / 8);
        }
    }

    fn bind_window_exprs(exprs: &[WindowExpr], schema: &Schema) -> Vec<WindowExpr> {
        let bind = |expr: Expr| {
            goose_ir::transform_expr_up_infallible(expr, &mut |e| {
                if let Expr::Column {
                    id,
                    qualifier,
                    name,
                    ..
                } = &e
                    && !id.is_bound()
                    && let Some(idx) = schema.resolve_column(*id, qualifier.as_deref(), name)
                {
                    return goose_ir::Transformed::yes(goose_ir::col_ref(schema.field(idx)));
                }
                goose_ir::Transformed::no(e)
            })
            .data
        };
        exprs
            .iter()
            .cloned()
            .map(|mut w| {
                w.args = w.args.into_iter().map(&bind).collect();
                w.partition_by = w.partition_by.into_iter().map(&bind).collect();
                w.order_by = w
                    .order_by
                    .into_iter()
                    .map(|mut s| {
                        s.expr = bind(s.expr);
                        s
                    })
                    .collect();
                w.filter = w.filter.map(|f| Box::new(bind(*f)));
                w
            })
            .collect()
    }

    fn batches() -> (Arc<Schema>, Vec<RowVector>) {
        let schema = Arc::new(
            Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("grp", DataType::Int64, false),
                Field::new("ord", DataType::Float64, true),
                Field::new("delta", DataType::Int64, false),
                Field::new("wide", DataType::Decimal(38, 0), false),
                Field::new("keep", DataType::Boolean, false),
            ])
            .with_global_ids(),
        );
        let batches = (0..32)
            .map(|chunk| {
                let columns = (0..schema.len())
                    .map(|i| {
                        let values: Vec<_> = (0..96)
                            .map(|n| {
                                let id = i64::from(chunk * 96 + n);
                                match i {
                                    0 => ScalarValue::Int64(id),
                                    1 => ScalarValue::Int64(if id < 2700 { 0 } else { id % 4 + 1 }),
                                    2 => match (id / 17 % 33, id % 2) {
                                        (0, _) => ScalarValue::Null(DataType::Float64),
                                        (1, _) => ScalarValue::Float64(f64::NAN),
                                        (2, 0) => ScalarValue::Float64(-0.0),
                                        (2, _) => ScalarValue::Float64(0.0),
                                        (n, _) => ScalarValue::Float64(n as f64),
                                    },
                                    3 => ScalarValue::Int64(id % 7),
                                    4 => {
                                        let magnitude = 10i128.pow(37);
                                        ScalarValue::Decimal128(
                                            if id % 2 == 0 { magnitude } else { -magnitude },
                                            38,
                                            0,
                                        )
                                    }
                                    _ => ScalarValue::Boolean(id % 4 != 0),
                                }
                            })
                            .collect();
                        Vector::from_scalars(&schema.fields[i].data_type, &values).unwrap()
                    })
                    .collect();
                RowVector::new(schema.clone(), columns).unwrap()
            })
            .collect();
        (schema, batches)
    }

    fn window(
        func: WindowFunc,
        args: Vec<Expr>,
        frame: Option<WindowFrame>,
        filter: Option<Expr>,
        kind: DataType,
    ) -> WindowExpr {
        WindowExpr {
            func,
            args,
            partition_by: vec![col("grp")],
            order_by: vec![SortExpr::new(col("ord"), true, true)],
            frame,
            filter: filter.map(Box::new),
            data_type: kind,
            ignore_nulls: false,
        }
    }

    fn stage_schema(windows: &[WindowExpr], limit: Option<usize>, input: &Schema) -> Schema {
        let names: Vec<String> = windows
            .iter()
            .enumerate()
            .map(|(i, w)| format!("{:?}_{i}", w.func))
            .collect();
        WindowExpr::stage_schema(windows, &names, limit, input).unwrap()
    }

    fn rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|batch| (0..batch.num_rows).map(|row| batch.get_row(row)))
            .collect();
        rows.sort_unstable_by(|a, b| a[0].cmp(&b[0]));
        rows
    }

    #[test]
    fn spilled_value_windows_preserve_distinct_zero_bits() {
        let (input, source) = batches();
        let exprs =
            [(WindowFunc::FirstValue, -0.0), (WindowFunc::LastValue, 0.0)].map(|(func, zero)| {
                window(
                    func,
                    vec![lit(ScalarValue::Float64(zero))],
                    None,
                    None,
                    DataType::Float64,
                )
            });
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig {
            batch_size: 96,
            num_drivers: 1,
            ..Default::default()
        };
        let expected = execute_batches(&source, &input, &exprs, None, &schema, &config).unwrap();
        let metrics = OperatorMetrics::new_arc();
        let actual = run_window_stage(
            BatchStream::from_references(source),
            (input.clone(), schema),
            (&exprs, None),
            &config,
            (
                Some(MemoryPool::new(192 * 1024)),
                Some(Arc::new(goose_io::DiskSpillRuntime::new(
                    std::env::temp_dir(),
                ))),
            ),
            (metrics.clone(), None),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        assert!(metrics.snapshot().spill_files > 0);
        let bits = |batches: &[RowVector]| {
            rows(batches)
                .iter()
                .map(|row| {
                    [input.len(), input.len() + 1].map(|i| {
                        let ScalarValue::Float64(value) = &row[i] else {
                            panic!("expected float")
                        };
                        value.to_bits()
                    })
                })
                .collect::<Vec<_>>()
        };
        let expected = bits(&expected);
        assert_eq!(expected[0], [(-0.0_f64).to_bits(), 0.0_f64.to_bits()]);
        assert_eq!(bits(&actual), expected);
    }

    #[test]
    fn spilled_window_retries_expanding_arguments_during_validation_and_replay() {
        use goose_ir::ScalarFunc;
        use goose_ir::scalar_fn;

        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let values = (0..256)
            .map(|i| ScalarValue::Utf8(["x", "y"][i % 2].into()))
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Utf8, &values).unwrap()],
        )
        .unwrap();
        let arg = scalar_fn(
            ScalarFunc::Length,
            vec![scalar_fn(
                ScalarFunc::Repeat,
                vec![col("s"), lit(65536_i64)],
            )],
        );
        let mut expr = window(
            WindowFunc::FirstValue,
            vec![arg.clone()],
            None,
            None,
            DataType::Int32,
        );
        expr.partition_by.clear();
        expr.order_by.clear();
        let pool = MemoryPool::new(8 << 20);
        let stage = WindowStage {
            input_schema: schema.clone(),
            exprs: &[expr],
            limit: None,
            schema,
            config: &ExecutionConfig::default(),
            pool: Some(pool.clone()),
            runtime: Some(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            ))),
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        let wide = RowVector::new(
            Arc::new(Schema::new(vec![
                Field::new("s", DataType::Utf8, false),
                Field::new("unused", DataType::Utf8, false),
            ])),
            vec![
                batch.column(0).clone(),
                Vector::new_constant(ScalarValue::Utf8("z".repeat(16 << 20)), 256),
            ],
        )
        .unwrap();
        let program = PreparedValue::default();
        let lengths = stage
            .eval_value(
                &wide,
                &arg,
                None,
                &mut stage.charge(),
                &mut input_allocations(&wide),
                |slice, active| {
                    if slice.num_rows < wide.num_rows {
                        assert!(slice.column(1).is_null(0));
                    }
                    program.eval(&arg, slice, active)
                },
            )
            .unwrap();
        assert_eq!(lengths.get_scalar(255), ScalarValue::Int32(65536));
        drop(program);
        let mut writer = RunWriter::new(&stage, "adaptive").unwrap();
        writer.write(&batch).unwrap();
        let run =
            sort_spill_reader_streaming(&stage, writer.finish().unwrap(), vec![], 256).unwrap();
        assert_eq!(run.ends, [256]);
        assert!(pool.peak_bytes() > 4 << 20);
        let mut cursor =
            ValueCursor::new(&stage, &run, Some((&arg, &run.programs[0].argument)), None);
        for row in 0..256 {
            assert_eq!(cursor.get(row).unwrap(), ScalarValue::Int32(65536));
        }
        drop(cursor);
        drop(run);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn partition_writer_releases_each_expanded_key_before_the_next() {
        use goose_ir::ScalarFunc;
        use goose_ir::scalar_fn;

        let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
        let values = (0..1024)
            .map(|i| if i % 2 == 0 { "a".into() } else { "b".into() })
            .collect::<Vec<ScalarValue>>();
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Utf8, &values).unwrap()],
        )
        .unwrap();
        let keys =
            [1024_i64, 1025, 1026].map(|n| scalar_fn(ScalarFunc::Repeat, vec![col("s"), lit(n)]));
        let pool = MemoryPool::new(2 << 20);
        let stage = WindowStage {
            input_schema: schema.clone(),
            exprs: &[],
            limit: None,
            schema,
            config: &ExecutionConfig {
                batch_size: 1024,
                num_drivers: 1,
                ..Default::default()
            },
            pool: Some(pool.clone()),
            runtime: Some(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            ))),
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        let mut writers = WindowPartitionWriters::new(&stage);
        writers.ingest(batch, &keys, 0).unwrap();
        let (runs, mixed) = writers.finish().unwrap();
        assert!(mixed);
        assert_eq!(runs.iter().map(|run| run.rows).sum::<usize>(), 1024);
        assert!(pool.peak_bytes() >= 1 << 20);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn compact_rank_restores_each_input_row_across_batches_and_null_peers() {
        let (input, batches) = batches();
        let mut exprs = [
            WindowFunc::RowNumber,
            WindowFunc::Rank,
            WindowFunc::DenseRank,
        ]
        .map(|func| window(func, vec![], None, None, DataType::Int64));
        for expr in &mut exprs {
            expr.order_by = vec![SortExpr::new(col("ord"), false, false)];
        }
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig::default();
        let pool = MemoryPool::new(512 * 1024);
        let stage = WindowStage {
            input_schema: input.clone(),
            exprs: &exprs,
            limit: None,
            schema: schema.clone(),
            config: &config,
            pool: Some(pool.clone()),
            runtime: None,
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        let expected = execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap();
        assert!(stage.compact_ranking());
        let mut charge = stage.charge();
        let actual = stage.rank_in_place(&batches, &mut charge, 4).unwrap();
        assert_eq!(rows(&actual), rows(&expected));
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(actual);
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn guarded_partition_replay_releases_unrelated_spill_payloads() {
        let input = Arc::new(
            Schema::new(vec![
                Field::new("flag", DataType::Boolean, false),
                Field::new("payload", DataType::Utf8, false),
                Field::new("c", DataType::Utf8, false),
                Field::new("d", DataType::Int64, false),
            ])
            .with_global_ids(),
        );
        let batches = (0..32)
            .map(|chunk| {
                let mut payload =
                    goose_vector::StringViewBuilder::with_capacity_and_bytes(32, 32 * 4096);
                let mut casts =
                    goose_vector::StringViewBuilder::with_capacity_and_bytes(32, 32 * 20);
                let mut flags = goose_vector::MutableBitmap::new_all_set(32);
                flags.unset(0);
                for row in 0..32 {
                    let id = chunk * 32 + row + 2;
                    payload.append_str(&format!("{id:04096}"));
                    casts.append_str(&format!("{id:020}"));
                }
                RowVector::new(
                    input.clone(),
                    vec![
                        Vector::Flat(FlatVector::Boolean {
                            values: flags.freeze(),
                            nulls: None,
                        }),
                        Vector::Flat(payload.finish()),
                        Vector::Flat(casts.finish()),
                        Vector::new_constant(1_i64.into(), 32),
                    ],
                )
                .unwrap()
            })
            .collect();
        let mut expr = window(WindowFunc::RowNumber, vec![], None, None, DataType::Int64);
        expr.order_by.clear();
        expr.partition_by = vec![Expr::Case {
            operand: None,
            when_then: vec![(
                goose_ir::col_ref(input.field(0)),
                goose_ir::cast(goose_ir::col_ref(input.field(2)), DataType::Int64),
            )],
            else_expr: Some(Box::new(goose_ir::binary(
                lit(1_i64),
                goose_ir::BinaryOp::IntDiv,
                goose_ir::col_ref(input.field(3)),
            ))),
            data_type: DataType::Int64,
        }];
        let exprs = [expr];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig {
            batch_size: 32,
            num_drivers: 1,
            ..Default::default()
        };
        let pool = MemoryPool::new(1 << 20);
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
        let output = run_window_stage(
            BatchStream::from_references(batches),
            (input, schema),
            (&exprs, None),
            &config,
            (Some(pool.clone()), Some(runtime.clone())),
            (OperatorMetrics::new_arc(), None),
        )
        .unwrap();
        // Each cast key is unique. The first row of each input batch shares key 1.
        let mut seen = TableSet::default();
        while let Some(batch) = output.next_batch().unwrap() {
            for row in 0..batch.num_rows {
                let ScalarValue::Utf8(c) = batch.column(2).get_scalar(row) else {
                    panic!("expected cast input");
                };
                assert_eq!(c.len(), 20);
                let id = c.parse::<i64>().unwrap();
                assert!(seen.insert(id));
                assert_eq!(
                    batch.column(1).get_scalar(row),
                    ScalarValue::Utf8(format!("{id:04096}"))
                );
                let rank = if (id - 2) % 32 == 0 {
                    (id - 2) / 32 + 1
                } else {
                    1
                };
                assert_eq!(batch.column(4).get_scalar(row), ScalarValue::Int64(rank));
            }
        }
        drop(output);
        assert_eq!(seen.len(), 1024);
        assert!(runtime.bytes_spilled() > 0);
        assert_eq!(runtime.live_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        assert_eq!(pool.reserved_bytes(), 0);

        // Direct regression check: materializing a 32-row batch of 20-char out-of-line
        // UTF-8 strings must size the buffer to the actual ~640B payload, never a 1 MiB chunk.
        let small_schema = Arc::new(Schema::new(vec![Field::new("c", DataType::Utf8, false)]));
        let mut small_builder =
            goose_vector::StringViewBuilder::with_capacity_and_bytes(32, 32 * 20);
        for row in 0..32 {
            small_builder.append_str(&format!("{row:020}"));
        }
        let small_batch =
            RowVector::new(small_schema, vec![Vector::Flat(small_builder.finish())]).unwrap();
        let materialized =
            goose_exec::test_utils::operators::window::spill::runs::materialize_slice(&small_batch)
                .unwrap();
        assert!(
            materialized.approx_memory_bytes() < 4096,
            "expected compact <4 KiB materialized slice, got {} bytes",
            materialized.approx_memory_bytes()
        );
    }

    #[test]
    fn spill_checks_partition_keys_across_the_batch_crossing_the_cap() {
        let input = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let batch = |c: &str, d| {
            RowVector::new(
                input.clone(),
                vec![
                    Vector::from_scalars(&DataType::Utf8, &vec![ScalarValue::Utf8(c.into()); 256])
                        .unwrap(),
                    Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(d); 256])
                        .unwrap(),
                ],
            )
            .unwrap()
        };
        for (batches, code) in [
            (
                vec![batch("1", 0), batch("bad", 1)],
                ErrorCode::TypeMismatch,
            ),
            (
                vec![batch("1", 0), batch("2", 1), batch("bad", 1)],
                ErrorCode::TypeMismatch,
            ),
            (
                vec![batch("1", 0), batch("2", 1), batch("3", 1)],
                ErrorCode::DivisionByZero,
            ),
        ] {
            let mut seen = TableSet::default();
            let first = batch_unique_bytes(&batches[0], &mut seen);
            let second = batch_unique_bytes(&batches[1], &mut seen);
            let cap = first + second - 1;
            let cast = goose_ir::cast(col("c"), DataType::Int64);
            let div = goose_ir::binary(lit(1_i64), goose_ir::BinaryOp::IntDiv, col("d"));
            let config = ExecutionConfig {
                batch_size: 512,
                num_drivers: 2,
                ..Default::default()
            };
            for (keys, expected_code) in [
                (vec![cast.clone(), div.clone()], code),
                (
                    vec![goose_ir::binary(cast, goose_ir::BinaryOp::Add, div)],
                    ErrorCode::DivisionByZero,
                ),
            ] {
                let mut expr = window(WindowFunc::RowNumber, vec![], None, None, DataType::Int64);
                expr.partition_by = keys;
                expr.order_by.clear();
                let exprs = [expr];
                let schema = Arc::new(stage_schema(&exprs, None, &input));
                let expected =
                    execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap_err();
                assert_eq!(expected.code, expected_code);
                let pool = MemoryPool::new(3 * cap);
                let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
                let metrics = OperatorMetrics::new_arc();
                let err = run_window_stage(
                    BatchStream::from_references(batches.clone()),
                    (input.clone(), schema),
                    (&exprs, None),
                    &config,
                    (Some(pool.clone()), Some(runtime.clone())),
                    (metrics.clone(), None),
                )
                .err()
                .expect("partition validation must fail before routing");
                assert_eq!(err.code, expected.code);
                assert_eq!(metrics.snapshot().spill_files, 1);
                assert!(runtime.bytes_spilled() > 0);
                assert_eq!(runtime.live_bytes(), 0);
                assert!(pool.peak_bytes() <= pool.limit_bytes());
                assert_eq!(pool.reserved_bytes(), 0);
            }
        }
    }

    #[test]
    fn parallel_partition_errors_follow_key_order_across_lanes() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("c", DataType::Utf8, false),
            Field::new("d", DataType::Int64, false),
        ]));
        let strings = (0..512)
            .map(|i| ScalarValue::Utf8(if i < 256 { "1" } else { "bad" }.into()))
            .collect::<Vec<_>>();
        let divisors = (0..512)
            .map(|i| ScalarValue::Int64(i64::from(i >= 256)))
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            schema.clone(),
            vec![
                Vector::from_scalars(&DataType::Utf8, &strings).unwrap(),
                Vector::from_scalars(&DataType::Int64, &divisors).unwrap(),
            ],
        )
        .unwrap();
        let keys = [
            goose_ir::cast(col("c"), DataType::Int64),
            goose_ir::binary(lit(1_i64), goose_ir::BinaryOp::IntDiv, col("d")),
        ];
        let config = ExecutionConfig {
            batch_size: 512,
            num_drivers: 2,
            ..Default::default()
        };
        let pool = MemoryPool::new(16 << 20);
        let stage = WindowStage {
            input_schema: schema.clone(),
            exprs: &[],
            limit: None,
            schema,
            config: &config,
            pool: Some(pool.clone()),
            runtime: Some(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            ))),
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        let mut writers = WindowPartitionWriters::new(&stage);
        let err = writers.ingest(batch, &keys, 0).unwrap_err();
        assert_eq!(err.code, ErrorCode::TypeMismatch);
        drop(writers);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn parallel_spill_partitions_preserve_peer_input_order() {
        let (input, chunks) = batches();
        let batch = RowVector::concat(input.clone(), &chunks).unwrap();
        let exprs = [window(
            WindowFunc::RowNumber,
            vec![],
            None,
            None,
            DataType::Int64,
        )];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig {
            batch_size: batch.num_rows,
            num_drivers: 4,
            ..Default::default()
        };
        let expected = execute_batches(&chunks, &input, &exprs, None, &schema, &config).unwrap();
        let pool = MemoryPool::new(16 << 20);
        let _workers = MorselThreadPool::enter_worker(Some(Arc::new(MorselThreadPool::new(4))));
        let entries = Mutex::new(0);
        let ready = parking_lot::Condvar::new();
        // Hold the first partition writer until another driver enters a different writer.
        let check = || {
            if goose_exec::test_utils::pool::current_pipeline_driver().is_some() {
                let mut entries = entries.lock();
                *entries += 1;
                if *entries == 1 {
                    ready.wait_for(&mut entries, std::time::Duration::from_secs(5));
                    assert!(*entries > 1, "partition writers must overlap");
                } else if *entries == 2 {
                    ready.notify_one();
                }
            }
            Ok(())
        };
        let stage = WindowStage {
            input_schema: input,
            exprs: &exprs,
            limit: None,
            schema,
            config: &config,
            pool: Some(pool.clone()),
            runtime: Some(Arc::new(goose_io::DiskSpillRuntime::new(
                std::env::temp_dir(),
            ))),
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &check,
        };
        let mut writers = WindowPartitionWriters::new(&stage);
        writers.ingest(batch, &exprs[0].partition_by, 0).unwrap();
        assert!(*entries.lock() >= 2);
        let (parts, mixed) = writers.finish().unwrap();
        assert!(mixed && parts.len() > 1);
        let actual = stage
            .evaluate_partitions(parts, 1)
            .unwrap()
            .into_batches()
            .unwrap();
        assert_eq!(rows(&actual), rows(&expected));
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn window_partition_splits_decoded_batch_under_shared_pool_pressure() {
        let schema = Arc::new(Schema::new(vec![Field::new("grp", DataType::Int64, false)]));
        let count = 1024i64;
        let values: Vec<_> = (0..count).map(ScalarValue::Int64).collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        let pool = MemoryPool::new(64 * 1024);
        let mut competing = MemoryReservation::new(Some(pool.clone()), "CompetingOperator");
        competing.try_grow(52 * 1024).unwrap();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let stage = WindowStage {
            input_schema: schema.clone(),
            exprs: &[],
            limit: None,
            schema,
            config: &ExecutionConfig::default(),
            pool: Some(pool.clone()),
            runtime: Some(runtime.clone()),
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        assert!(batch.approx_memory_bytes() < stage.available());
        assert!(batch.approx_memory_bytes() * 2 + count as usize * 16 > stage.available());
        let mut writers = WindowPartitionWriters::new(&stage);
        writers.ingest(batch, &[col("grp")], 0).unwrap();
        let (runs, mixed_hashes) = writers.finish().unwrap();
        assert!(mixed_hashes);
        assert!(runs.iter().any(|run| run.reader.num_batches() > 1));
        let mut observed = Vec::new();
        for run in runs {
            for index in 0..run.reader.num_batches() {
                let batch = run.reader.read_batch(index).unwrap();
                observed.extend((0..batch.num_rows).map(|row| batch.column(0).get_scalar(row)));
            }
        }
        observed.sort_unstable();
        assert_eq!(observed, values);
        assert_eq!(pool.reserved_bytes(), competing.bytes());
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(competing);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(stage);
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_window_rechunks_an_oversized_upstream_batch() {
        let input = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Int64, false),
            Field::new("ord", DataType::Int64, false),
        ]));
        let count = 32_768;
        let orders: Vec<_> = (0..count as i64).rev().map(ScalarValue::Int64).collect();
        let source = RowVector::new(
            input.clone(),
            vec![
                Vector::new_constant(ScalarValue::Int64(0), count),
                Vector::from_scalars(&DataType::Int64, &orders).unwrap(),
            ],
        )
        .unwrap();
        let pool = MemoryPool::new(192 * 1024);
        assert!(source.approx_memory_bytes() > pool.limit_bytes());
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let metrics = OperatorMetrics::new_arc();
        let exprs = [window(
            WindowFunc::RowNumber,
            vec![],
            None,
            None,
            DataType::Int64,
        )];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig {
            batch_size: 8192,
            ..Default::default()
        };
        let output = run_window_stage(
            BatchStream::from_references(vec![source]),
            (input, schema),
            (&exprs, None),
            &config,
            (Some(pool.clone()), Some(runtime.clone())),
            (metrics.clone(), None),
        )
        .unwrap();
        let mut seen = 0;
        while let Some(batch) = output.next_batch().unwrap() {
            for row in 0..batch.num_rows {
                assert_eq!(batch.column(1).get_scalar(row), ScalarValue::Int64(seen));
                seen += 1;
                assert_eq!(batch.column(2).get_scalar(row), ScalarValue::Int64(seen));
            }
        }
        assert_eq!(seen, count as i64);
        assert!(metrics.snapshot().spill_files > 0);
        drop(output);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_window_reports_an_unrepresentable_row_as_memory_limit_exceeded() {
        let input = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Utf8,
            false,
        )]));
        let pool = MemoryPool::new(192 * 1024);
        let value = ScalarValue::Utf8("x".repeat(pool.limit_bytes() + 1));
        let source = RowVector::new(input.clone(), vec![Vector::new_constant(value, 1)]).unwrap();
        let mut rank = window(WindowFunc::RowNumber, vec![], None, None, DataType::Int64);
        rank.partition_by.clear();
        rank.order_by.clear();
        let exprs = [rank];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let result = run_window_stage(
            BatchStream::from_references(vec![source]),
            (input, schema),
            (&exprs, None),
            &ExecutionConfig::default(),
            (Some(pool.clone()), Some(runtime.clone())),
            (OperatorMetrics::new_arc(), None),
        );
        assert_eq!(result.err().unwrap().code, ErrorCode::MemoryLimitExceeded);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_window_flushes_expanding_offset_output_and_retries_current_row() {
        let input = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let count = 289;
        let values: Vec<_> = (0..count as i64).map(ScalarValue::Int64).collect();
        let source = RowVector::new(
            input.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        let fallback = ScalarValue::Utf8("z".repeat(8192));
        let mut lead = window(
            WindowFunc::Lead,
            vec![lit("v"), lit(1_000i64), Expr::Literal(fallback.clone())],
            None,
            None,
            DataType::Utf8,
        );
        lead.partition_by.clear();
        lead.order_by.clear();
        let mut rank = window(WindowFunc::RowNumber, vec![], None, None, DataType::Int64);
        rank.partition_by.clear();
        rank.order_by.clear();
        let exprs = [lead, rank];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let pool = MemoryPool::new(192 * 1024);
        let mut competing = MemoryReservation::new(Some(pool.clone()), "CompetingOperator");
        competing.try_grow(72 * 1024).unwrap();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let metrics = OperatorMetrics::new_arc();
        let config = ExecutionConfig {
            batch_size: 256,
            ..Default::default()
        };
        let output = run_window_stage(
            BatchStream::from_references(vec![source]),
            (input, schema),
            (&exprs, None),
            &config,
            (Some(pool.clone()), Some(runtime.clone())),
            (metrics.clone(), None),
        )
        .unwrap();
        let mut seen = 0;
        while let Some(batch) = output.next_batch().unwrap() {
            assert!(batch.num_rows <= 2);
            for row in 0..batch.num_rows {
                assert_eq!(batch.column(0).get_scalar(row), ScalarValue::Int64(seen));
                assert_eq!(batch.column(1).get_scalar(row), fallback);
                seen += 1;
                assert_eq!(batch.column(2).get_scalar(row), ScalarValue::Int64(seen));
            }
        }
        assert_eq!(seen, count as i64);
        assert!(metrics.snapshot().spill_files > 0);
        drop(output);
        assert_eq!(pool.reserved_bytes(), competing.bytes());
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(competing);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }

    // Each key has more peers than fit in an ordered spill batch. Expected aggregates
    // describe one copy of each key, with its one-based input position as the value.
    fn check_spilled_range(
        keys: &[ScalarValue],
        nulls_first: bool,
        start: Bound<goose_ir::RangeOffset>,
        end: Bound<goose_ir::RangeOffset>,
        expected: &[Option<[i64; 4]>],
    ) {
        use goose_ir::ScalarValue::Int64;
        // Three groups of two eight-byte columns exceed the 64 KiB input budget.
        const COPIES: usize = 1536;
        let ty = keys[0].data_type();
        let input = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ord", ty.clone(), true),
        ]));
        let source = keys
            .iter()
            .enumerate()
            .map(|(i, key)| {
                let ids = vec![Int64(i as i64 + 1); COPIES];
                let keys = vec![key.clone(); COPIES];
                RowVector::new(
                    input.clone(),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                        Vector::from_scalars(&ty, &keys).unwrap(),
                    ],
                )
                .unwrap()
            })
            .collect();
        let frame = WindowFrame::Range { start, end };
        let exprs = [
            WindowFunc::Sum,
            WindowFunc::Count,
            WindowFunc::Min,
            WindowFunc::Max,
        ]
        .map(|func| {
            let mut expr = window(func, vec![col("id")], Some(frame), None, DataType::Int64);
            expr.partition_by.clear();
            expr.order_by[0].nulls_first = nulls_first;
            expr
        });
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let metrics = OperatorMetrics::new_arc();
        let pool = MemoryPool::new(192 * 1024);
        let config = ExecutionConfig {
            batch_size: 64,
            num_drivers: 1,
            ..Default::default()
        };
        let output = run_window_stage(
            BatchStream::from_references(source),
            (input, schema),
            (&exprs, None),
            &config,
            (
                Some(pool.clone()),
                Some(Arc::new(goose_io::DiskSpillRuntime::new(
                    std::env::temp_dir(),
                ))),
            ),
            (metrics.clone(), None),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        assert!(metrics.snapshot().spill_files > 0);
        let actual = rows(&output);
        assert_eq!(actual.len(), expected.len() * COPIES);
        for (i, group) in actual.chunks(COPIES).enumerate() {
            let null = ScalarValue::Null(DataType::Int64);
            let values = match expected[i] {
                Some([sum, count, min, max]) => [
                    Int64(sum * COPIES as i64),
                    Int64(count * COPIES as i64),
                    Int64(min),
                    Int64(max),
                ],
                None => [null.clone(), Int64(0), null.clone(), null],
            };
            for row in group {
                assert_eq!(row[0], Int64(i as i64 + 1));
                assert_eq!(row[2..], values, "key {:?}", keys[i]);
            }
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn spilled_numeric_range_handles_empty_frames_and_extreme_peers() {
        use goose_ir::ScalarValue::*;
        check_spilled_range(
            &[Int64(0), Int64(1), Int64(2)],
            false,
            Bound::Following(goose_ir::RangeOffset::Exact(2, 0)),
            Bound::Following(goose_ir::RangeOffset::Exact(1, 0)),
            &[None; 3],
        );
        check_spilled_range(
            &[
                Int64(i64::MIN),
                Int64(i64::MIN + 1),
                Int64(i64::MAX),
                Null(DataType::Int64),
            ],
            true,
            Bound::Preceding(goose_ir::RangeOffset::Exact(1, 0)),
            Bound::Following(goose_ir::RangeOffset::Exact(1, 0)),
            &[
                Some([3, 2, 1, 2]),
                Some([3, 2, 1, 2]),
                Some([3, 1, 3, 3]),
                Some([4, 1, 4, 4]),
            ],
        );
        check_spilled_range(
            &[
                Decimal128(0, 38, 24),
                Decimal128(5 * 10i128.pow(23), 38, 24),
                Decimal128(5 * 10i128.pow(23) + 1, 38, 24),
            ],
            false,
            Bound::CurrentRow,
            Bound::Following(goose_ir::RangeOffset::new(&Float64(0.5)).unwrap()),
            &[Some([3, 2, 1, 2]), Some([5, 2, 2, 3]), Some([3, 1, 3, 3])],
        );
        check_spilled_range(
            &[
                Float64(f64::NEG_INFINITY),
                Float64(-9007199254740992.0),
                Float64(1.0),
                Float64(f64::INFINITY),
                Float64(f64::NAN),
                Null(DataType::Float64),
            ],
            false,
            Bound::CurrentRow,
            Bound::Following(goose_ir::RangeOffset::Exact(9007199254740993, 0)),
            &[
                Some([1, 1, 1, 1]),
                Some([5, 2, 2, 3]),
                Some([3, 1, 3, 3]),
                Some([4, 1, 4, 4]),
                Some([5, 1, 5, 5]),
                Some([6, 1, 6, 6]),
            ],
        );
    }

    #[test]
    fn frame_scratch_obeys_the_pool_and_releases_on_failure() {
        use goose_exec::test_utils::operators::window::execute_batches_with_pool;
        use goose_ir::RangeOffset;

        let input = Schema::new(vec![
            Field::new("ord", DataType::TimestampMicros, true),
            Field::new("v", DataType::Float64, false),
        ]);
        // Subtracting one month regresses from Feb 28 at 23:00 to 01:00.
        let n = 4097;
        let ts = [(2, 28, 12), (3, 29, 23), (3, 30, 1)].map(|(m, d, h)| {
            goose_ir::types::days_from_civil_wide(2025, m, d) * 86_400_000_000 + h * 3_600_000_000
        });
        // A NULL key excludes optional packed-sort scratch from the measured peak.
        let mut valid = vec![true; n];
        valid[n - 1] = false;
        let batches = [RowVector::new(
            Arc::new(input.clone()),
            vec![
                Vector::Flat(FlatVector::TimestampMicros {
                    values: (0..n).map(|i| ts[i * 3 / n]).collect::<Vec<_>>().into(),
                    nulls: Some(goose_vector::Bitmap::from_bools(&valid)),
                }),
                Vector::Flat(FlatVector::Float64 {
                    values: vec![1.0; n].into(),
                    nulls: None,
                }),
            ],
        )
        .unwrap()];
        let expr = |func: WindowFunc, extra: bool| {
            let frame = match func {
                WindowFunc::Min | WindowFunc::Avg if extra => Some(WindowFrame::Range {
                    start: Bound::Preceding(RangeOffset::interval(1, 0).unwrap()),
                    end: Bound::CurrentRow,
                }),
                WindowFunc::Lag => None,
                _ => Some(WindowFrame::Rows {
                    start: Bound::CurrentRow,
                    end: if extra || func == WindowFunc::Min {
                        Bound::UnboundedFollowing
                    } else {
                        Bound::CurrentRow
                    },
                }),
            };
            let mut w = window(func, vec![col("v")], frame, None, DataType::Float64);
            w.partition_by.clear();
            w.ignore_nulls = extra && func.is_value();
            w
        };
        let run = |func, extra, limit| {
            let exprs = [expr(func, extra)];
            let output = stage_schema(&exprs, None, &input);
            let pool = MemoryPool::new(limit);
            let result = execute_batches_with_pool(
                &batches,
                &input,
                &exprs,
                None,
                &output,
                &goose_exec::ExecutionConfig::default(),
                Some(pool.clone()),
            );
            let error = result.err().map(|e| e.code);
            assert_eq!(pool.reserved_bytes(), 0);
            (pool.peak_bytes(), error)
        };
        for func in [
            WindowFunc::FirstValue,
            WindowFunc::Lag,
            WindowFunc::Sum,
            WindowFunc::Min,
        ] {
            let (peak, error) = run(func, false, 1 << 24);
            assert_eq!(error, None);
            assert_eq!(run(func, true, 1 << 24).1, None);
            assert_eq!(
                run(func, true, peak).1,
                Some(goose_ir::ErrorCode::MemoryLimitExceeded),
                "{func:?}"
            );
        }

        // The input fits, but a regressing AVG frame needs an 8192-leaf tree.
        // A failed reservation must leave every input row available for spill.
        let exprs = [expr(WindowFunc::Avg, true)];
        let output = stage_schema(&exprs, None, &input);
        let pool = MemoryPool::new(780 * 1024);
        let metrics = OperatorMetrics::new_arc();
        let runtime = goose_io::DiskSpillRuntime::new(std::env::temp_dir());
        let result = run_window_stage(
            BatchStream::from_references(batches.into()),
            (Arc::new(input), Arc::new(output)),
            (&exprs, None),
            &ExecutionConfig::default().with_num_drivers(1),
            (Some(pool.clone()), Some(Arc::new(runtime))),
            (metrics.clone(), None),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        assert!(metrics.snapshot().spill_files > 0);
        let actual = rows(&result);
        assert_eq!(actual.len(), n);
        assert!(actual.iter().all(|row| row[2] == ScalarValue::Float64(1.0)));
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn spilled_float_range_offsets_compare_exact_distances() {
        use goose_ir::ScalarValue::*;
        let offset = |f| goose_ir::RangeOffset::new(&Float64(f)).unwrap();
        let lone = |n| Some([n, 1, n, n]);
        check_spilled_range(
            &[
                Float64(f64::NEG_INFINITY),
                Float64(-1e308),
                Float64(1e308),
                Float64(f64::INFINITY),
                Float64(f64::NAN),
            ],
            false,
            Bound::Preceding(offset(1e308)),
            Bound::Following(offset(1e308)),
            &[lone(1), lone(2), lone(3), lone(4), lone(5)],
        );
        let keys = [Float64(9007199254740994.0), Float64(9007199254740996.0)];
        for (f, expected) in [(1.0, [lone(1), lone(2)]), (2.0, [Some([3, 2, 1, 2]); 2])] {
            check_spilled_range(
                &keys,
                false,
                Bound::Preceding(offset(f)),
                Bound::Following(offset(f)),
                &expected,
            );
        }
    }

    #[test]
    fn spilled_skewed_window_matches_in_memory_frames_and_dynamic_offset() {
        let (input, source) = batches();
        let exprs = [
            window(WindowFunc::Rank, vec![], None, None, DataType::Int64),
            window(WindowFunc::DenseRank, vec![], None, None, DataType::Int64),
            window(
                WindowFunc::Count,
                vec![],
                None,
                Some(col("keep")),
                DataType::Int64,
            ),
            window(
                WindowFunc::Sum,
                vec![col("id")],
                Some(WindowFrame::Rows {
                    start: Bound::Preceding(11),
                    end: Bound::Following(9),
                }),
                Some(col("keep")),
                DataType::Int64,
            ),
            window(
                WindowFunc::LastValue,
                vec![col("id")],
                Some(WindowFrame::Range {
                    start: Bound::Preceding(goose_ir::RangeOffset::Exact(25, 1)),
                    end: Bound::Following(goose_ir::RangeOffset::Exact(1, 0)),
                }),
                None,
                DataType::Int64,
            ),
            window(
                WindowFunc::Avg,
                vec![col("wide")],
                Some(WindowFrame::Rows {
                    start: Bound::UnboundedPreceding,
                    end: Bound::UnboundedFollowing,
                }),
                None,
                DataType::Float64,
            ),
            window(
                WindowFunc::Lead,
                vec![col("id"), col("delta"), lit(-1i64)],
                None,
                None,
                DataType::Int64,
            ),
            window(
                WindowFunc::Min,
                vec![col("ord")],
                Some(WindowFrame::Rows {
                    start: Bound::CurrentRow,
                    end: Bound::UnboundedFollowing,
                }),
                Some(col("keep")),
                DataType::Float64,
            ),
        ];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig {
            batch_size: 96,
            num_drivers: 1,
            ..Default::default()
        };
        let expected = execute_batches(&source, &input, &exprs, None, &schema, &config).unwrap();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let pool = MemoryPool::new(192 * 1024);
        let metrics = OperatorMetrics::new_arc();
        let output = run_window_stage(
            BatchStream::from_references(source.clone()),
            (input.clone(), schema.clone()),
            (&exprs, None),
            &config,
            (Some(pool.clone()), Some(runtime.clone())),
            (metrics.clone(), None),
        )
        .unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = output.next_batch().unwrap() {
            actual.push(batch);
        }
        assert_eq!(rows(&actual), rows(&expected));
        assert!(metrics.snapshot().spill_files > 0);
        drop(output);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        let check_no_spill = run_window_stage(
            BatchStream::from_references(source),
            (input, schema),
            (&exprs, None),
            &config,
            (Some(pool.clone()), None),
            (OperatorMetrics::new_arc(), None),
        );
        assert_eq!(
            check_no_spill.err().unwrap().code,
            ErrorCode::MemoryLimitExceeded
        );
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        assert!(std::fs::read_dir(&dir).is_ok_and(|mut dir| dir.next().is_none()));
        std::fs::remove_dir(dir).unwrap();
    }

    #[test]
    fn spilled_window_preserves_rank_peer_prefix_and_fallible_frame_inputs() {
        let (input, source) = batches();
        let mut ranking = [
            window(WindowFunc::Rank, vec![], None, None, DataType::Int64),
            window(WindowFunc::Count, vec![], None, None, DataType::Int64),
        ];
        for expr in &mut ranking {
            expr.partition_by.clear();
        }
        let config = ExecutionConfig {
            batch_size: 96,
            num_drivers: 1,
            ..Default::default()
        };
        let pool = MemoryPool::new(96 * 1024);
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let execute = |exprs: &[WindowExpr], limit| {
            let bound = bind_window_exprs(exprs, &input);
            let schema = Arc::new(stage_schema(&bound, limit, &input));
            run_window_stage(
                BatchStream::from_references(source.clone()),
                (input.clone(), schema),
                (&bound, limit),
                &config,
                (Some(pool.clone()), Some(runtime.clone())),
                (OperatorMetrics::new_arc(), None),
            )
        };
        let limit = Some(2);
        let bound_ranking = bind_window_exprs(&ranking, &input);
        let schema = stage_schema(&bound_ranking, limit, &input);
        let expected =
            execute_batches(&source, &input, &bound_ranking, limit, &schema, &config).unwrap();
        let actual = execute(&ranking, limit).unwrap().into_batches().unwrap();
        assert_eq!(rows(&actual), rows(&expected));
        assert_eq!(pool.reserved_bytes(), 0);

        for (first, limit) in [
            (WindowFunc::RowNumber, None),
            (WindowFunc::Rank, None),
            (WindowFunc::DenseRank, Some(3)),
        ] {
            let mut expressions = vec![window(first, vec![], None, None, DataType::Int64)];
            if first == WindowFunc::Rank {
                expressions.push(window(
                    WindowFunc::DenseRank,
                    vec![],
                    None,
                    None,
                    DataType::Int64,
                ));
            }
            for expr in &mut expressions {
                expr.partition_by.clear();
            }
            let bound_exprs = bind_window_exprs(&expressions, &input);
            let schema = stage_schema(&bound_exprs, limit, &input);
            let expected =
                execute_batches(&source, &input, &bound_exprs, limit, &schema, &config).unwrap();
            let actual = execute(&expressions, limit)
                .unwrap()
                .into_batches()
                .unwrap();
            assert_eq!(rows(&actual), rows(&expected));
            assert_eq!(pool.reserved_bytes(), 0);
        }
        let mut aggregate = window(
            WindowFunc::Sum,
            vec![Expr::BinaryExpr {
                left: Box::new(lit(1i64)),
                op: goose_ir::BinaryOp::IntDiv,
                right: Box::new(goose_ir::col_typed(None, "id", DataType::Int64)),
                data_type: DataType::Int64,
            }],
            Some(WindowFrame::Rows {
                start: Bound::Following(1),
                end: Bound::Following(1),
            }),
            None,
            DataType::Int64,
        );
        aggregate.partition_by.clear();
        aggregate.order_by = vec![SortExpr::new(col("id"), true, false)];
        let error = execute(&[aggregate.clone()], None).err().unwrap();
        assert_eq!(error.code, ErrorCode::DivisionByZero);
        assert_eq!(pool.reserved_bytes(), 0);
        aggregate.filter = Some(Box::new(col("keep")));
        let result = execute(&[aggregate], None).unwrap().into_batches().unwrap();
        assert_eq!(
            result.iter().map(RowVector::active_rows).sum::<usize>(),
            3072
        );
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        assert!(std::fs::read_dir(&dir).is_ok_and(|mut dir| dir.next().is_none()));
        std::fs::remove_dir(dir).unwrap();
    }

    // Ensure the operator does not require filesystem capabilities beyond the
    // abstract spill runtime when there is no input.
    struct EmptyRuntime;

    impl SpillRuntime for EmptyRuntime {
        fn create_spill_file(&self, _: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            panic!("empty input cannot spill")
        }

        fn bytes_spilled(&self) -> u64 {
            0
        }

        fn files_created(&self) -> u64 {
            0
        }
    }

    #[test]
    fn empty_window_does_not_open_a_spill_file() {
        let output = run_window_stage(
            BatchStream::default(),
            (Arc::new(Schema::empty()), Arc::new(Schema::empty())),
            (&[], None),
            &ExecutionConfig::default(),
            (Some(MemoryPool::new(0)), Some(Arc::new(EmptyRuntime))),
            (OperatorMetrics::new_arc(), None),
        )
        .unwrap();
        assert!(output.next_batch().unwrap().is_none());
    }

    #[test]
    fn shared_dictionary_input_batches_deduplicate_label_slab_charge() {
        let label_count = 4_096usize;
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..label_count)
                    .map(|i| {
                        ScalarValue::Utf8(format!(
                            "shared_dictionary_product_label_payload_{i:06}_padding_0123456789"
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap()
            .to_flat(),
        );
        let input_schema = Arc::new(
            Schema::new(vec![
                Field::new("grp", DataType::Int64, false),
                Field::new("label", DataType::Utf8, true),
                Field::new("metric", DataType::Int64, false),
            ])
            .with_global_ids(),
        );
        let num_batches = 32usize;
        let rows_per_batch = 64usize;
        let pool = MemoryPool::new(2 << 20);
        let mut upstream = SpillableBatchBuffer::new(
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            "RollupOutput",
        );
        let mut source = Vec::with_capacity(num_batches);
        let mut naive_sum = 0usize;
        for b in 0..num_batches {
            let grps: Vec<_> = (0..rows_per_batch)
                .map(|r| ScalarValue::Int64(((b * rows_per_batch + r) % 4) as i64))
                .collect();
            let indices: Vec<u32> = (0..rows_per_batch)
                .map(|r| ((b * rows_per_batch + r) % label_count) as u32)
                .collect();
            let metrics: Vec<_> = (0..rows_per_batch)
                .map(|r| ScalarValue::Int64((b * rows_per_batch + r) as i64))
                .collect();
            let batch = RowVector::new(
                Arc::clone(&input_schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &grps).unwrap(),
                    Vector::Dictionary(goose_vector::DictionaryVector {
                        indices: goose_vector::AlignedBuffer::from_slice(&indices),
                        values: Arc::clone(&labels),
                        nulls: None,
                    }),
                    Vector::from_scalars(&DataType::Int64, &metrics).unwrap(),
                ],
            )
            .unwrap();
            naive_sum += batch.approx_memory_bytes();
            upstream.push(batch.clone()).unwrap();
            source.push(batch);
        }
        // Without shared-slab deduplication, 32 batches x ~320 KiB labels exceeds 8 MiB
        // and would spuriously trigger spilling inside a 2 MiB pool.
        assert!(naive_sum > pool.limit_bytes() * 4);
        let stream = upstream.finish().unwrap();
        let exprs = bind_window_exprs(
            &[WindowExpr {
                func: WindowFunc::Rank,
                args: vec![],
                partition_by: vec![col("grp")],
                order_by: vec![SortExpr::new(col("metric"), false, false)],
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            }],
            &input_schema,
        );
        let limit = Some(10);
        let out_schema = Arc::new(stage_schema(&exprs, limit, &input_schema));
        let config = ExecutionConfig::default().with_num_drivers(2);
        let actual = run_window_stage(
            stream,
            (Arc::clone(&input_schema), Arc::clone(&out_schema)),
            (&exprs, limit),
            &config,
            (Some(pool.clone()), Some(Arc::new(EmptyRuntime))),
            (OperatorMetrics::new_arc(), None),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        let expected =
            execute_batches(&source, &input_schema, &exprs, limit, &out_schema, &config).unwrap();
        let mut actual_rows: Vec<_> = actual
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
            .collect();
        let mut expected_rows: Vec<_> = expected
            .iter()
            .flat_map(|b| (0..b.num_rows).map(|r| b.get_row(r)))
            .collect();
        actual_rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        expected_rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(actual_rows, expected_rows);
        assert!(
            pool.peak_bytes() < pool.limit_bytes(),
            "peak={} limit={}",
            pool.peak_bytes(),
            pool.limit_bytes()
        );
        drop(actual);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn dropping_first_batch_or_compacting_prefix_keeps_shared_slab_charged() {
        let label_count = 4_096usize;
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..label_count)
                    .map(|i| {
                        ScalarValue::Utf8(format!(
                            "shared_slab_survivor_payload_{i:06}_padding_0123456789abcdef"
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap()
            .to_flat(),
        );
        let mut slab_bytes = 0usize;
        labels
            .to_vector()
            .visit_allocations(&mut |_, bytes| slab_bytes += bytes);
        assert!(slab_bytes > 200 * 1024);

        let input_schema = Arc::new(
            Schema::new(vec![
                Field::new("grp", DataType::Int64, false),
                Field::new("label", DataType::Utf8, true),
                Field::new("metric", DataType::Int64, false),
            ])
            .with_global_ids(),
        );
        let mk_batch = |metric_base: i64| {
            let rows = 64usize;
            let grps = vec![ScalarValue::Int64(0); rows];
            let indices: Vec<u32> = (0..rows).map(|r| (r % label_count) as u32).collect();
            let metrics: Vec<_> = (0..rows)
                .map(|r| ScalarValue::Int64(metric_base + r as i64))
                .collect();
            RowVector::new(
                Arc::clone(&input_schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &grps).unwrap(),
                    Vector::Dictionary(goose_vector::DictionaryVector {
                        indices: goose_vector::AlignedBuffer::from_slice(&indices),
                        values: Arc::clone(&labels),
                        nulls: None,
                    }),
                    Vector::from_scalars(&DataType::Int64, &metrics).unwrap(),
                ],
            )
            .unwrap()
        };

        // 1. Dropping earlier batches and their reservations while later batches still hold the
        //    shared `Arc` slab must keep `pool.reserved_bytes() >= slab_bytes` until the very last
        //    surviving owner drops.
        let pool = MemoryPool::new(4 << 20);
        let mut batches = vec![mk_batch(0), mk_batch(1_000), mk_batch(2_000)];
        let mut charges: Vec<MemoryReservation> = batches
            .iter()
            .map(|b| charge_batch(b, Some(pool.clone()), "WindowExec", None).unwrap())
            .collect();
        let charged_all = pool.reserved_bytes();
        assert!(charged_all >= slab_bytes);
        assert!(charged_all < slab_bytes * 2);
        assert_eq!(Arc::strong_count(&labels), 4); // test local + 3 batches

        batches.remove(0);
        charges.remove(0);
        assert_eq!(Arc::strong_count(&labels), 3);
        assert!(
            pool.reserved_bytes() >= slab_bytes,
            "dropping batch 0 must not release shared slab held by surviving batches: reserved={} slab={}",
            pool.reserved_bytes(),
            slab_bytes
        );

        batches.remove(0);
        charges.remove(0);
        assert_eq!(Arc::strong_count(&labels), 2);
        assert!(
            pool.reserved_bytes() >= slab_bytes,
            "dropping batch 1 must not release shared slab held by final surviving batch: reserved={} slab={}",
            pool.reserved_bytes(),
            slab_bytes
        );

        // 2. Running `compact_prefix` on both a single batch (where `take` may retain `labels`) and
        //    multiple batches (where `RowVector::concat` materializes the surviving rows into fresh
        //    flat strings and releases `labels`): whenever any surviving batch still holds `labels`
        //    (`strong_count > 1`), both `pool.reserved_bytes()` and `buffered_bytes` must stay >=
        //    `slab_bytes`; when all references are released (`strong_count == 1`), reservation
        //    tracks the materialized survivors accurately.
        let exprs = bind_window_exprs(
            &[WindowExpr {
                func: WindowFunc::Rank,
                args: vec![],
                partition_by: vec![col("grp")],
                order_by: vec![SortExpr::new(col("metric"), false, false)],
                frame: None,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
            }],
            &input_schema,
        );
        let out_schema = Arc::new(stage_schema(&exprs, Some(4), &input_schema));
        let config = ExecutionConfig::default().with_num_drivers(2);
        let check = || Ok(());
        let stage = WindowStage {
            input_schema: Arc::clone(&input_schema),
            exprs: &exprs,
            limit: Some(4),
            schema: out_schema,
            config: &config,
            pool: Some(pool.clone()),
            runtime: None,
            metrics: OperatorMetrics::new_arc(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &check,
        };

        let mut single_seen = TableSet::default();
        let mut single_bytes: usize = batches
            .iter()
            .map(|b| batch_unique_bytes(b, &mut single_seen))
            .sum();
        assert!(
            stage
                .compact_prefix(
                    &mut batches,
                    &mut charges,
                    &mut single_seen,
                    &mut single_bytes,
                    4,
                    WindowFunc::Rank,
                )
                .unwrap()
        );
        assert_eq!(batches.iter().map(RowVector::active_rows).sum::<usize>(), 4);
        if Arc::strong_count(&labels) > 1 {
            assert!(
                pool.reserved_bytes() >= slab_bytes && single_bytes >= slab_bytes,
                "retained dictionary slab must remain charged: reserved={} buffered={} slab={}",
                pool.reserved_bytes(),
                single_bytes,
                slab_bytes
            );
        } else {
            assert!(pool.reserved_bytes() >= single_bytes);
        }
        drop(charges);
        drop(batches);
        assert_eq!(Arc::strong_count(&labels), 1);
        assert_eq!(pool.reserved_bytes(), 0);

        let mut multi_batches = vec![mk_batch(1_000), mk_batch(2_000)];
        let mut multi_charges: Vec<_> = multi_batches
            .iter()
            .map(|b| charge_batch(b, Some(pool.clone()), "WindowExec", None).unwrap())
            .collect();
        let mut seen = TableSet::default();
        let mut buffered_bytes: usize = multi_batches
            .iter()
            .map(|b| batch_unique_bytes(b, &mut seen))
            .sum();
        assert!(
            stage
                .compact_prefix(
                    &mut multi_batches,
                    &mut multi_charges,
                    &mut seen,
                    &mut buffered_bytes,
                    4,
                    WindowFunc::Rank,
                )
                .unwrap()
        );
        assert_eq!(
            multi_batches
                .iter()
                .map(RowVector::active_rows)
                .sum::<usize>(),
            4
        );
        if Arc::strong_count(&labels) > 1 {
            assert!(pool.reserved_bytes() >= slab_bytes && buffered_bytes >= slab_bytes);
        } else {
            assert!(pool.reserved_bytes() >= buffered_bytes);
        }
        drop(multi_charges);
        drop(multi_batches);
        assert_eq!(Arc::strong_count(&labels), 1);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    #[test]
    fn fused_post_filter_matches_exact_rows_and_preserves_metrics_in_memory_and_spill() {
        use goose_ir::BinaryOp;
        use goose_ir::Field;

        let input = Arc::new(Schema::new(vec![
            Field::new("p", DataType::Int64, false),
            Field::new("o", DataType::Int64, false),
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]));
        let mut exprs = vec![
            window(
                WindowFunc::Max,
                vec![col("a")],
                Some(WindowFrame::Rows {
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                None,
                DataType::Int64,
            ),
            window(
                WindowFunc::Max,
                vec![col("b")],
                Some(WindowFrame::Rows {
                    start: Bound::UnboundedPreceding,
                    end: Bound::CurrentRow,
                }),
                None,
                DataType::Int64,
            ),
        ];
        for e in &mut exprs {
            e.partition_by = vec![col("p")];
            e.order_by = vec![SortExpr::new(col("o"), false, false)];
        }
        let schema =
            Arc::new(WindowExpr::stage_schema(&exprs, &["max_a", "max_b"], None, &input).unwrap());
        let w0 = schema.field(4).name.clone();
        let w1 = schema.field(5).name.clone();
        let pred = goose_ir::binary(col(&w0), BinaryOp::Gt, col(&w1));

        let mut batches = Vec::new();
        for chunk in 0..4 {
            let mut p = Vec::new();
            let mut o = Vec::new();
            let mut a = Vec::new();
            let mut b = Vec::new();
            for i in 0..256i64 {
                let row = chunk * 256 + i;
                p.push(ScalarValue::Int64(row % 16));
                o.push(ScalarValue::Int64(row));
                // Only every 32nd row has a > b in running max.
                a.push(ScalarValue::Int64(if row % 32 == 0 { row * 2 } else { 1 }));
                b.push(ScalarValue::Int64(row));
            }
            batches.push(
                RowVector::new(
                    input.clone(),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &p).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &o).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &a).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &b).unwrap(),
                    ],
                )
                .unwrap(),
            );
        }

        let config = ExecutionConfig {
            batch_size: 128,
            ..ExecutionConfig::default().with_num_drivers(2)
        };
        let baseline = execute_batches(&batches, &input, &exprs, None, &schema, &config).unwrap();
        let expected_filter = FilterOp::new(pred.clone(), 0.5, OperatorMetrics::new_arc());
        assert!(expected_filter.can_filter_final_groups(&schema));
        let mut expected_batches = Vec::new();
        for b in baseline {
            if let Some(f) = expected_filter.process(b).unwrap() {
                expected_batches.push(f);
            }
        }
        let expected_rows = rows(&expected_batches);
        assert!(!expected_rows.is_empty());
        assert!(expected_rows.len() < 1024);

        // 1. In-memory fused post_filter.
        let win_metrics = OperatorMetrics::new_arc();
        let filter_op = FilterOp::new(pred.clone(), 0.5, OperatorMetrics::new_arc());
        let mut buf = SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "in");
        for b in &batches {
            buf.push(b.clone()).unwrap();
        }
        let out_stream = run_window_stage(
            buf.finish().unwrap(),
            (input.clone(), schema.clone()),
            (&exprs, None),
            &config,
            (None, None),
            (win_metrics.clone(), Some(&filter_op)),
        )
        .unwrap();
        let mut actual_inmem = Vec::new();
        while let Some(b) = out_stream.next_batch().unwrap() {
            actual_inmem.push(b);
        }
        assert_eq!(rows(&actual_inmem), expected_rows);
        assert_eq!(win_metrics.snapshot().rows_out, 1024);
        assert_eq!(filter_op.metrics.snapshot().rows_in, 1024);
        assert_eq!(
            filter_op.metrics.snapshot().rows_out,
            expected_rows.len() as u64
        );

        // 2. Forced-spill fused post_filter (tight 64 KiB pool).
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let pool = MemoryPool::new(64 * 1024);
        let win_metrics_spill = OperatorMetrics::new_arc();
        let filter_op_spill = FilterOp::new(pred, 0.5, OperatorMetrics::new_arc());
        let mut buf = SpillableBatchBuffer::new(
            Some(pool.clone()),
            Some(runtime.clone()),
            OperatorMetrics::new_arc(),
            "in_spill",
        );
        for b in &batches {
            buf.push(b.clone()).unwrap();
        }
        let out_stream = run_window_stage(
            buf.finish().unwrap(),
            (input, schema),
            (&exprs, None),
            &config,
            (Some(pool.clone()), Some(runtime.clone())),
            (win_metrics_spill.clone(), Some(&filter_op_spill)),
        )
        .unwrap();
        let mut actual_spill = Vec::new();
        while let Some(b) = out_stream.next_batch().unwrap() {
            actual_spill.push(b);
        }
        drop(out_stream);
        assert_eq!(rows(&actual_spill), expected_rows);
        assert_eq!(win_metrics_spill.snapshot().rows_out, 1024);
        assert_eq!(filter_op_spill.metrics.snapshot().rows_in, 1024);
        assert_eq!(
            filter_op_spill.metrics.snapshot().rows_out,
            expected_rows.len() as u64
        );
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn bounded_pool_compact_rank_never_silently_drops_input_on_oom() {
        let n = 2_048usize;
        let labels = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..4usize)
                    .map(|i| ScalarValue::Utf8(format!("p{i}_{}", "x".repeat(2_000))))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
            .to_flat(),
        );
        let indices: Vec<u32> = (0..n).map(|r| (r % 4) as u32).collect();
        let ord_vals: Vec<ScalarValue> = (0..n).map(|r| ScalarValue::Int64(r as i64)).collect();
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("part", DataType::Utf8, false),
            Field::new("ord", DataType::Int64, false),
        ]));
        let batch = RowVector::new(
            Arc::clone(&input_schema),
            vec![
                Vector::Dictionary(goose_vector::DictionaryVector {
                    indices: goose_vector::AlignedBuffer::from_slice(&indices),
                    values: Arc::clone(&labels),
                    nulls: None,
                }),
                Vector::from_scalars(&DataType::Int64, &ord_vals).unwrap(),
            ],
        )
        .unwrap();
        let exprs = vec![WindowExpr {
            func: WindowFunc::Rank,
            args: vec![],
            partition_by: vec![col("part")],
            order_by: vec![SortExpr {
                expr: col("ord"),
                asc: true,
                nulls_first: false,
            }],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }];
        let out_schema = Arc::new(stage_schema(&exprs, None, &input_schema));
        let config = ExecutionConfig::default().with_num_drivers(2);

        let collect_rows = |stream: BatchStream| -> Vec<(String, i64, i64)> {
            let mut out = Vec::new();
            while let Some(b) = stream.next_batch().unwrap() {
                let b = b.compact();
                for r in 0..b.num_rows {
                    let ScalarValue::Utf8(p) = b.column(0).get_scalar(r) else {
                        panic!("expected Utf8 part");
                    };
                    let ScalarValue::Int64(o) = b.column(1).get_scalar(r) else {
                        panic!("expected Int64 ord");
                    };
                    let ScalarValue::Int64(rk) = b.column(2).get_scalar(r) else {
                        panic!("expected Int64 rk");
                    };
                    out.push((p, o, rk));
                }
            }
            out.sort();
            out
        };

        // Reference result under unbounded pool.
        let mut ref_buf =
            SpillableBatchBuffer::new(None, None, OperatorMetrics::new_arc(), "ref_in");
        ref_buf.push(batch.clone()).unwrap();
        let ref_stream = run_window_stage(
            ref_buf.finish().unwrap(),
            (Arc::clone(&input_schema), Arc::clone(&out_schema)),
            (&exprs, None),
            &config,
            (None, None),
            (OperatorMetrics::new_arc(), None),
        )
        .unwrap();
        let expected = collect_rows(ref_stream);
        assert_eq!(expected.len(), n);

        // Sweep bounded pool budgets (no spill runtime) across the window between
        // `work_bytes` admission and post-`concat_batches` `charge_vector` OOM so that
        // any failure after `drop_input_early` would have cleared `buffered` is exercised.
        // Every budget must either produce exact `expected` rows or return
        // `MemoryLimitExceeded` — NEVER silently return 0 rows.
        let mut saw_oom_or_fallback = false;
        for kib in [128, 256, 320, 352, 368, 384, 400, 416, 448, 512] {
            let pool = MemoryPool::new(kib * 1024);
            let mut buf = SpillableBatchBuffer::new(
                Some(pool.clone()),
                None,
                OperatorMetrics::new_arc(),
                "bounded_in",
            );
            buf.push(batch.clone()).unwrap();
            let res = run_window_stage(
                buf.finish().unwrap(),
                (Arc::clone(&input_schema), Arc::clone(&out_schema)),
                (&exprs, None),
                &config,
                (Some(pool.clone()), None),
                (OperatorMetrics::new_arc(), None),
            );
            match res {
                Ok(stream) => {
                    let got = collect_rows(stream);
                    assert_eq!(
                        got.len(),
                        expected.len(),
                        "bounded-pool ({kib} KiB) compact_rank returned wrong row count"
                    );
                    assert!(
                        got == expected,
                        "bounded-pool ({kib} KiB) compact_rank returned mismatched rows"
                    );
                }
                Err(err) => {
                    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
                    saw_oom_or_fallback = true;
                }
            }
            assert_eq!(pool.reserved_bytes(), 0);
        }
        assert!(
            saw_oom_or_fallback,
            "sweep must exercise MemoryLimitExceeded"
        );
    }

    #[test]
    fn batch2_window_functions_and_interval_range_match_under_spill() {
        let input = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Int64, false),
            Field::new("ts", DataType::TimestampMicros, true),
            Field::new("val", DataType::Int64, true),
            Field::new("pad", DataType::Utf8, false),
        ]));
        let total = 320usize;
        let pad = "p".repeat(120);
        let mut source = Vec::new();
        for start in (0..total).step_by(64) {
            let len = 64.min(total - start);
            let mut grp = Vec::with_capacity(len);
            let mut ts = Vec::with_capacity(len);
            let mut val = Vec::with_capacity(len);
            let mut pads = Vec::with_capacity(len);
            for i in start..start + len {
                let g = (i % 4) as i64;
                grp.push(ScalarValue::Int64(g));
                let t = if i % 29 == 0 {
                    ScalarValue::Null(DataType::TimestampMicros)
                } else {
                    ScalarValue::TimestampMicros(((i / 2) as i64) * 600_000_000)
                };
                ts.push(t);
                val.push(if i % 3 == 0 {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64((i as i64) * 7)
                });
                pads.push(ScalarValue::Utf8(format!("{pad}-{i}")));
            }
            source.push(
                RowVector::new_with_rows(
                    input.clone(),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &grp).unwrap(),
                        Vector::from_scalars(&DataType::TimestampMicros, &ts).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &val).unwrap(),
                        Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                    ],
                    len,
                )
                .unwrap(),
            );
        }
        let mk = |func, args, frame, ignore_nulls, dt| WindowExpr {
            func,
            args,
            partition_by: vec![col("grp")],
            order_by: vec![SortExpr::new(col("ts"), true, false)],
            frame,
            filter: None,
            ignore_nulls,
            data_type: dt,
        };
        let thirty_min = goose_ir::RangeOffset::interval(0, 1_800_000_000).unwrap();
        let exprs = vec![
            mk(
                WindowFunc::Ntile,
                vec![lit(5i64)],
                None,
                false,
                DataType::Int64,
            ),
            mk(
                WindowFunc::PercentRank,
                vec![],
                None,
                false,
                DataType::Float64,
            ),
            mk(WindowFunc::CumeDist, vec![], None, false, DataType::Float64),
            mk(
                WindowFunc::FirstValue,
                vec![col("val")],
                Some(WindowFrame::Rows {
                    start: Bound::Preceding(5),
                    end: Bound::Following(5),
                }),
                true,
                DataType::Int64,
            ),
            mk(
                WindowFunc::LastValue,
                vec![col("val")],
                Some(WindowFrame::Rows {
                    start: Bound::Preceding(5),
                    end: Bound::Following(5),
                }),
                true,
                DataType::Int64,
            ),
            mk(
                WindowFunc::NthValue,
                vec![col("val"), lit(2i64)],
                Some(WindowFrame::Rows {
                    start: Bound::Preceding(5),
                    end: Bound::Following(5),
                }),
                true,
                DataType::Int64,
            ),
            mk(
                WindowFunc::Lag,
                vec![col("val"), lit(2i64), lit(-1i64)],
                None,
                true,
                DataType::Int64,
            ),
            mk(
                WindowFunc::Lead,
                vec![col("val"), lit(2i64), lit(-2i64)],
                None,
                true,
                DataType::Int64,
            ),
            mk(
                WindowFunc::Sum,
                vec![col("val")],
                Some(WindowFrame::Range {
                    start: Bound::Preceding(thirty_min),
                    end: Bound::Following(thirty_min),
                }),
                false,
                DataType::Int64,
            ),
        ];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig {
            batch_size: 64,
            num_drivers: 1,
            ..Default::default()
        };
        let expected = execute_batches(&source, &input, &exprs, None, &schema, &config).unwrap();
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let pool = MemoryPool::new(192 * 1024);
        let metrics = OperatorMetrics::new_arc();
        let output = run_window_stage(
            BatchStream::from_references(source),
            (input, schema),
            (&exprs, None),
            &config,
            (Some(pool.clone()), Some(runtime.clone())),
            (metrics.clone(), None),
        )
        .unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = output.next_batch().unwrap() {
            actual.push(batch);
        }
        assert!(metrics.snapshot().spill_files > 0);
        let mut actual_rows = rows(&actual);
        let mut expected_rows = rows(&expected);
        actual_rows.sort();
        expected_rows.sort();
        assert_eq!(actual_rows, expected_rows);
        drop(output);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn timestamp_calendar_month_range_non_monotonic_matches_in_memory_and_spill() {
        let input = Arc::new(Schema::new(vec![
            Field::new("grp", DataType::Int64, false),
            Field::new("ts", DataType::TimestampMicros, false),
            Field::new("val", DataType::Int64, true),
            Field::new("pad", DataType::Utf8, false),
        ]));
        let ts_of = |y, m, d, h: i64| {
            let days = goose_ir::types::days_from_civil_wide(y, m, d);
            ScalarValue::TimestampMicros(days * 86_400_000_000 + h * 3_600_000_000)
        };
        // Exact calendar-month clamping counterexample:
        //   2025-02-28 12:00 (100)
        //   2025-03-29 23:00 (10)  -> -1 month = 2025-02-28 23:00 (excludes row 0)
        //   2025-03-30 01:00 (1)   -> -1 month = 2025-02-28 01:00 (re-includes row 0!)
        // Repeat across 40 partitions with padding so spill triggers cleanly.
        let pad = "m".repeat(512);
        let mut source = Vec::new();
        for g in 0..40i64 {
            let grp = vec![ScalarValue::Int64(g); 4];
            let ts = vec![
                ts_of(2025, 2, 28, 12),
                ts_of(2025, 3, 29, 23),
                ts_of(2025, 3, 30, 1),
                ts_of(2025, 3, 31, 0),
            ];
            let val = vec![
                ScalarValue::Int64(100),
                ScalarValue::Null(DataType::Int64),
                ScalarValue::Int64(10),
                ScalarValue::Int64(1),
            ];
            let pads = (0..4)
                .map(|i| ScalarValue::Utf8(format!("{pad}-{g}-{i}")))
                .collect::<Vec<_>>();
            source.push(
                RowVector::new_with_rows(
                    input.clone(),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &grp).unwrap(),
                        Vector::from_scalars(&DataType::TimestampMicros, &ts).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &val).unwrap(),
                        Vector::from_scalars(&DataType::Utf8, &pads).unwrap(),
                    ],
                    4,
                )
                .unwrap(),
            );
        }
        let one_month = goose_ir::RangeOffset::interval(1, 0).unwrap();
        for asc in [true, false] {
            let frame = if asc {
                WindowFrame::Range {
                    start: Bound::Preceding(one_month),
                    end: Bound::CurrentRow,
                }
            } else {
                WindowFrame::Range {
                    start: Bound::CurrentRow,
                    end: Bound::Following(one_month),
                }
            };
            let mk = |func, args, ignore_nulls| WindowExpr {
                func,
                args,
                partition_by: vec![col("grp")],
                order_by: vec![SortExpr::new(col("ts"), asc, false)],
                frame: Some(frame),
                filter: None,
                ignore_nulls,
                data_type: DataType::Int64,
            };
            let exprs = vec![
                mk(WindowFunc::Sum, vec![col("val")], false),
                mk(WindowFunc::Min, vec![col("val")], false),
                mk(WindowFunc::Max, vec![col("val")], false),
                mk(WindowFunc::FirstValue, vec![col("val")], true),
                mk(WindowFunc::LastValue, vec![col("val")], true),
                mk(WindowFunc::NthValue, vec![col("val"), lit(2i64)], true),
            ];
            let schema = Arc::new(stage_schema(&exprs, None, &input));
            let config = ExecutionConfig {
                batch_size: 16,
                num_drivers: 1,
                ..Default::default()
            };
            let expected =
                execute_batches(&source, &input, &exprs, None, &schema, &config).unwrap();
            let dir = std::env::temp_dir().join(goose_io::new_run_id());
            let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
            let pool = MemoryPool::new(128 * 1024);
            let metrics = OperatorMetrics::new_arc();
            let output = run_window_stage(
                BatchStream::from_references(source.clone()),
                (input.clone(), schema),
                (&exprs, None),
                &config,
                (Some(pool.clone()), Some(runtime.clone())),
                (metrics.clone(), None),
            )
            .unwrap();
            let mut actual = Vec::new();
            while let Some(batch) = output.next_batch().unwrap() {
                actual.push(batch);
            }
            assert!(metrics.snapshot().spill_files > 0);
            let mut actual_rows = rows(&actual);
            let mut expected_rows = rows(&expected);
            actual_rows.sort();
            expected_rows.sort();
            assert_eq!(actual_rows, expected_rows, "asc={asc}");
            // Verify row 2 (2025-03-30 01:00) re-includes row 0 (2025-02-28 12:00, val=100)
            // in BOTH ASC and DESC!
            let row_mar30 = actual_rows
                .iter()
                .find(|r| r[0] == ScalarValue::Int64(0) && r[1] == ts_of(2025, 3, 30, 1))
                .expect("mar30 row");
            // SUM = 100 + 10 = 110, MIN = 10, MAX = 100.
            assert_eq!(row_mar30[4], ScalarValue::Int64(110), "asc={asc} SUM");
            assert_eq!(row_mar30[5], ScalarValue::Int64(10), "asc={asc} MIN");
            assert_eq!(row_mar30[6], ScalarValue::Int64(100), "asc={asc} MAX");
            if asc {
                assert_eq!(row_mar30[7], ScalarValue::Int64(100), "asc FIRST_VALUE");
                assert_eq!(row_mar30[8], ScalarValue::Int64(10), "asc LAST_VALUE");
                assert_eq!(row_mar30[9], ScalarValue::Int64(10), "asc NTH_VALUE(2)");
            } else {
                assert_eq!(row_mar30[7], ScalarValue::Int64(10), "desc FIRST_VALUE");
                assert_eq!(row_mar30[8], ScalarValue::Int64(100), "desc LAST_VALUE");
                assert_eq!(row_mar30[9], ScalarValue::Int64(100), "desc NTH_VALUE(2)");
            }
            drop(output);
            assert_eq!(pool.reserved_bytes(), 0);
            drop(runtime);
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    #[test]
    fn spilled_nth_value_validates_non_positive_index_on_empty_frame() {
        let input = Arc::new(Schema::new(vec![
            Field::new("seq", DataType::Int64, false),
            Field::new("val", DataType::Int64, true),
            Field::new("bad_n", DataType::Int64, false),
            Field::new("pad", DataType::Utf8, false),
        ]));
        let pad = "x".repeat(1024);
        let len = 128usize;
        let batch = RowVector::new_with_rows(
            input.clone(),
            vec![
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..len as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
                Vector::from_scalars(
                    &DataType::Int64,
                    &(0..len as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
                )
                .unwrap(),
                Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(0); len]).unwrap(),
                Vector::from_scalars(
                    &DataType::Utf8,
                    &(0..len)
                        .map(|i| ScalarValue::Utf8(format!("{pad}-{i}")))
                        .collect::<Vec<_>>(),
                )
                .unwrap(),
            ],
            len,
        )
        .unwrap();
        // Frame ROWS BETWEEN 5 PRECEDING AND 3 PRECEDING is empty for row 0.
        let exprs = vec![WindowExpr {
            func: WindowFunc::NthValue,
            args: vec![col("val"), col("bad_n")],
            partition_by: vec![],
            order_by: vec![SortExpr::new(col("seq"), true, false)],
            frame: Some(WindowFrame::Rows {
                start: Bound::Preceding(5),
                end: Bound::Preceding(3),
            }),
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Int64,
        }];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig {
            batch_size: 32,
            num_drivers: 1,
            ..Default::default()
        };
        let inmem_err = execute_batches(
            std::slice::from_ref(&batch),
            &input,
            &exprs,
            None,
            &schema,
            &config,
        )
        .unwrap_err();
        assert_eq!(inmem_err.code, ErrorCode::InvalidSql);

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let pool = MemoryPool::new(96 * 1024);
        let metrics = OperatorMetrics::new_arc();
        let output = run_window_stage(
            BatchStream::from_references(vec![batch]),
            (input, schema),
            (&exprs, None),
            &config,
            (Some(pool.clone()), Some(runtime.clone())),
            (metrics, None),
        );
        let spill_err = match output {
            Ok(stream) => {
                let mut err = None;
                loop {
                    match stream.next_batch() {
                        Ok(Some(_)) => {}
                        Ok(None) => break,
                        Err(e) => {
                            err = Some(e);
                            break;
                        }
                    }
                }
                err.expect("spilled NTH_VALUE(x, 0) on empty frame must fail")
            }
            Err(e) => e,
        };
        assert_eq!(spill_err.code, ErrorCode::InvalidSql);
        assert_eq!(pool.reserved_bytes(), 0);
        drop(runtime);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn spillable_window_leaves_pool_headroom_and_declines_unfunded_packed_scratch() {
        let input = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("region", DataType::Int32, false),
            Field::new("day", DataType::Int32, false),
            Field::new("price", DataType::Decimal(12, 2), false),
        ]));
        let n = 2048usize;
        let ids: Vec<_> = (0..n as i64).map(ScalarValue::Int64).collect();
        let regions: Vec<_> = (0..n as i32).map(|i| ScalarValue::Int32(i % 4)).collect();
        let days: Vec<_> = (0..n as i32)
            .map(|i| ScalarValue::Int32((i * 31) % 365))
            .collect();
        let prices: Vec<_> = (0..n as i128)
            .map(|i| ScalarValue::Decimal128((i * 13) % 10_007 + 100, 12, 2))
            .collect();
        let batch = RowVector::new(
            input.clone(),
            vec![
                Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                Vector::from_scalars(&DataType::Int32, &regions).unwrap(),
                Vector::from_scalars(&DataType::Int32, &days).unwrap(),
                Vector::from_scalars(&DataType::Decimal(12, 2), &prices).unwrap(),
            ],
        )
        .unwrap();
        let exprs = [WindowExpr {
            func: WindowFunc::Sum,
            args: vec![col("price")],
            partition_by: vec![col("region")],
            order_by: vec![
                SortExpr::new(col("day"), true, false),
                SortExpr::new(col("id"), true, false),
            ],
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Decimal(38, 2),
        }];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let config = ExecutionConfig {
            batch_size: 256,
            num_drivers: 1,
            ..Default::default()
        };

        // Measure the exact in-memory peak with a roomy pool (packed prefix scan enabled).
        let roomy_pool = MemoryPool::new(16 << 20);
        let roomy_metrics = OperatorMetrics::new_arc();
        let roomy_out = run_window_stage(
            BatchStream::from_references(vec![batch.clone()]),
            (input.clone(), schema.clone()),
            (&exprs, None),
            &config,
            (Some(roomy_pool.clone()), None),
            (roomy_metrics, None),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        let expected = rows(&roomy_out);
        let inmem_peak = roomy_pool.peak_bytes();
        assert!(
            config
                .fast_paths
                .selections()
                .count(goose_exec::FastPath::WindowPrefixScan)
                > 0,
            "roomy pool should admit packed WindowPrefixScan"
        );
        drop(roomy_out);
        assert_eq!(roomy_pool.reserved_bytes(), 0);

        // A budget just above `inmem_peak` leaves less than `limit / 4` (and `< limit / 8`)
        // free after `work_bytes`:
        // - Without a spill runtime, execution still finishes in memory and declines optional
        //   packed scratch without OOMing.
        // - With a spill runtime, `WindowStage` declines the near-full in-memory run and spills
        //   cleanly while leaving headroom for concurrent readers/exchanges.
        let tight = inmem_peak + inmem_peak / 20;
        let non_spill_cfg = ExecutionConfig {
            batch_size: 256,
            num_drivers: 1,
            ..Default::default()
        };
        let non_spill_pool = MemoryPool::new(tight);
        let non_spill_metrics = OperatorMetrics::new_arc();
        let non_spill_out = run_window_stage(
            BatchStream::from_references(vec![batch.clone()]),
            (input.clone(), schema.clone()),
            (&exprs, None),
            &non_spill_cfg,
            (Some(non_spill_pool.clone()), None),
            (non_spill_metrics.clone(), None),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        assert_eq!(rows(&non_spill_out), expected);
        assert_eq!(non_spill_metrics.snapshot().spilled_bytes, 0);
        assert_eq!(
            non_spill_cfg
                .fast_paths
                .selections()
                .count(goose_exec::FastPath::WindowPrefixScan),
            0,
            "tight bounded pool without 1/8 headroom must decline optional packed scratch"
        );
        drop(non_spill_out);
        assert_eq!(non_spill_pool.reserved_bytes(), 0);

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let spill_pool = MemoryPool::new(tight);
        let spill_metrics = OperatorMetrics::new_arc();
        let spill_out = run_window_stage(
            BatchStream::from_references(vec![batch]),
            (input, schema),
            (&exprs, None),
            &non_spill_cfg,
            (Some(spill_pool.clone()), Some(runtime.clone())),
            (spill_metrics.clone(), None),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        assert_eq!(rows(&spill_out), expected);
        assert!(
            spill_metrics.snapshot().spilled_bytes > 0,
            "spillable window must spill instead of filling the pool past its 1/4 headroom"
        );
        drop(spill_out);
        assert_eq!(spill_pool.reserved_bytes(), 0);
        assert!(spill_pool.peak_bytes() <= spill_pool.limit_bytes());
        drop(runtime);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn dictionary_partition_key_folds_to_constant_and_selects_prefix_scan_at_2_mib() {
        let input = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("day", DataType::Int32, false),
            Field::new("region", DataType::Utf8, false),
            Field::new("price", DataType::Decimal(12, 2), false),
        ]));
        let region_dict_values = Arc::new(
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..5)
                    .map(|i| ScalarValue::Utf8(format!("region-{i}")))
                    .collect::<Vec<_>>(),
            )
            .unwrap()
            .to_flat(),
        );
        let total_rows = 20_000usize;
        let stripe = 2_048usize;
        let mut batches = Vec::new();
        let mut offset = 0usize;
        while offset < total_rows {
            let len = stripe.min(total_rows - offset);
            let ids = goose_vector::AlignedBuffer::from_fn(len, |i| (offset + i + 1) as i64);
            let days = goose_vector::AlignedBuffer::from_fn(len, |i| {
                (((offset + i + 1) * 31) % 365) as i32
            });
            let region_codes =
                goose_vector::AlignedBuffer::from_fn(len, |i| ((offset + i + 1) % 5) as u32);
            let prices = goose_vector::AlignedBuffer::from_fn(len, |i| {
                (((offset + i + 1) * 13) % 10_007) as i128
            });
            batches.push(
                RowVector::new(
                    input.clone(),
                    vec![
                        Vector::Flat(goose_vector::FlatVector::Int64 {
                            values: ids,
                            nulls: None,
                        }),
                        Vector::Flat(goose_vector::FlatVector::Int32 {
                            values: days,
                            nulls: None,
                        }),
                        Vector::Dictionary(goose_vector::DictionaryVector {
                            values: Arc::clone(&region_dict_values),
                            indices: region_codes,
                            nulls: None,
                        }),
                        Vector::Flat(goose_vector::FlatVector::Decimal128 {
                            values: prices,
                            precision: 12,
                            scale: 2,
                            nulls: None,
                        }),
                    ],
                )
                .unwrap(),
            );
            offset += len;
        }

        // Single-partition rows materialized from a dictionary UTF-8 key must fold to a
        // Constant vector just like flat UTF-8 keys so spilled runs stay compact.
        let r0_indices: Vec<u32> = (0..batches[0].num_rows as u32)
            .filter(|&r| (r as usize + 1).is_multiple_of(5))
            .collect();
        let materialized = materialize_rows(&batches[0], &r0_indices).unwrap();
        assert!(
            matches!(
                materialized.column(2),
                Vector::Constant(c) if *c.value() == ScalarValue::Utf8("region-0".into())
            ),
            "dictionary UTF-8 partition key should fold to Constant in materialize_rows"
        );

        let exprs = [WindowExpr {
            func: goose_ir::WindowFunc::Sum,
            args: vec![col("price")],
            partition_by: vec![col("region")],
            order_by: vec![
                SortExpr::new(col("day"), true, false),
                SortExpr::new(col("id"), true, false),
            ],
            frame: None,
            filter: None,
            ignore_nulls: false,
            data_type: DataType::Decimal(38, 2),
        }];
        let schema = Arc::new(stage_schema(&exprs, None, &input));
        let expected = rows(
            &execute_batches(
                &batches,
                &input,
                &exprs,
                None,
                &schema,
                &ExecutionConfig::default(),
            )
            .unwrap(),
        );

        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let pool = MemoryPool::new(2 << 20);
        let config = ExecutionConfig::default()
            .with_num_drivers(2)
            .with_memory_limit_bytes(Some(2 << 20));
        let metrics = OperatorMetrics::new_arc();
        let out = run_window_stage(
            BatchStream::from_references(batches),
            (input, schema),
            (&exprs, None),
            &config,
            (Some(pool.clone()), Some(runtime.clone())),
            (metrics, None),
        )
        .unwrap()
        .into_batches()
        .unwrap();
        assert_eq!(rows(&out), expected);
        assert_eq!(
            config
                .fast_paths
                .selections()
                .count(goose_exec::FastPath::WindowPrefixScan),
            5,
            "all 5 spilled partitions should select WindowPrefixScan within 2 MiB with headroom"
        );
        drop(out);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(runtime);
        let _ = std::fs::remove_dir_all(dir);
    }
}

mod extrema_tests {
    use std::cmp::Ordering;
    use std::sync::Arc;

    use goose_exec::config::ExecutionConfig;
    use goose_exec::memory_pool::MemoryPool;
    use goose_exec::metrics::OperatorMetrics;
    use goose_exec::test_utils::operators::window::spill::WindowStage;
    use goose_exec::test_utils::operators::window::spill::extrema::*;
    use goose_ir::DataType;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;

    #[test]
    fn extremum_stack_releases_entries_before_metadata_and_rotates_one_decoded_block() {
        let pool = MemoryPool::new(32 * 1024);
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let metrics = OperatorMetrics::new_arc();
        let stage = WindowStage {
            input_schema: Arc::new(Schema::new(Vec::new())),
            exprs: &[],
            limit: None,
            schema: Arc::new(Schema::new(Vec::new())),
            config: &ExecutionConfig::default(),
            pool: Some(pool.clone()),
            runtime: Some(runtime.clone()),
            metrics: metrics.clone(),
            post_filter: None,
            cancelled: None,
            parent_cancelled: None,
            check_cancelled: &|| Ok(()),
        };
        let mut queue = ExtremaQueue::new(&stage, &DataType::Utf8, 16, Ordering::Less);
        let value = |row: usize| ScalarValue::Utf8(format!("{row:03}{}", "z".repeat(700)));
        for row in 0..6 {
            queue.push(row, value(row)).unwrap();
        }
        let mut saturate = stage.charge();
        saturate.try_grow(stage.available()).unwrap();
        assert_eq!(stage.available(), 0);
        queue.back.flush().unwrap();
        drop(saturate);
        for row in 6..71 {
            queue.push(row, value(row)).unwrap();
        }
        for row in 0..71 {
            queue.discard_before(row).unwrap();
            assert_eq!(queue.result().unwrap(), Some(value(row)));
        }
        queue.discard_before(71).unwrap();
        assert_eq!(queue.result().unwrap(), None);
        assert!(metrics.snapshot().spill_files > 2);
        drop(queue);
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= pool.limit_bytes());
        drop(stage);
        drop(runtime);
        std::fs::remove_dir(dir).unwrap();
    }
}
