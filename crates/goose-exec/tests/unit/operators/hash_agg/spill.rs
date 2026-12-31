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

use std::sync::Arc;

use goose_exec::OperatorMetrics;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::test_utils::operators::hash_agg::HashAggMode;
use goose_exec::test_utils::operators::hash_agg::exec::HashAggExec;
use goose_exec::test_utils::operators::hash_agg::spill::*;
use goose_exec::test_utils::operators::hash_join::spill::StagedSpillPartition;
use goose_exec::test_utils::spill_buffer::BatchStream;
use goose_exec::test_utils::spill_buffer::SpillableBatchBuffer;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn pressured_partition_writes_each_frame_immediately() {
    let pool = MemoryPool::new(1 << 20);
    let mut peer = MemoryReservation::new(Some(pool.clone()), "Peer");
    // Occupy > 75% of the pool (leaving < 25% headroom) so staging writes immediately.
    peer.try_grow(pool.limit_bytes() * 3 / 4 + 1).unwrap();
    let mut partition = StagedSpillPartition::new(Some(pool.clone()), 1, "Staging");
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let mut frames = 0;
    for k in 1..=3 {
        let col = Vector::new_constant(ScalarValue::Int64(k), 1);
        let batch = RowVector::new(schema.clone(), vec![col]).unwrap();
        partition
            .push(batch, false, &mut |_, frame| {
                assert_eq!(frame.num_rows, 1);
                frames += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(frames, k);
        assert_eq!(pool.reserved_bytes(), peer.bytes());
    }
}

#[test]
fn forced_spill_accounts_for_each_split_write() {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_exec::error::ExecError;
    use goose_exec::test_utils::spill_arbiter::SpillWork;
    use goose_vector::IoError;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;
    use goose_vector::SpillRuntime;

    #[derive(Clone, Default)]
    struct FailSecond {
        attempts: Arc<AtomicUsize>,
    }

    impl SpillRuntime for FailSecond {
        fn create_spill_file(&self, _tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            assert_eq!(
                self.attempts.load(Ordering::Relaxed),
                0,
                "expected one partition"
            );
            Ok(Box::new(self.clone()))
        }
        fn bytes_spilled(&self) -> u64 {
            u64::from(self.attempts.load(Ordering::Relaxed) > 0)
        }
        fn files_created(&self) -> u64 {
            1
        }
    }

    impl SpillFileWriter for FailSecond {
        fn retained_bytes(&self) -> usize {
            0
        }
        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            assert_eq!(batch.num_rows, 1);
            if self.attempts.fetch_add(1, Ordering::Relaxed) != 0 {
                exn::bail!(IoError::internal("second split write"));
            }
            Ok(1)
        }
        fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
            panic!("a failed spill cannot publish a reader")
        }
    }

    // A key and COUNT frame exceeds 4 KiB of encoder workspace even for two
    // groups. Force a multi-group partition down to single-row writes.
    let schema = Schema::from_fields([Field::new("k", DataType::Int64, false)]);
    let batch =
        goose_test_kit::fixtures::row_batch(&schema, &[(0..64).map(ScalarValue::Int64).collect()]);
    let pool = MemoryPool::new(4096);
    let agg = Arc::new(
        HashAggExec::new(
            vec![col("k")],
            &[goose_ir::count_star()],
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::from_fields([
                schema.field(0).clone(),
                Field::new("cnt", DataType::Int64, false),
            ])),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool)),
    );

    for (budget, expected, writes) in [
        (0, ErrorCode::MemoryLimitExceeded, 1),
        (1, ErrorCode::Cancelled, 1),
        (1, ErrorCode::Internal, 2),
    ] {
        let runtime = Arc::new(FailSecond::default());
        let spill =
            AggSpillCoordinator::new(agg.clone(), runtime.clone(), batch.num_rows, Some(&pool), 1);
        let mut state = agg.new_driver_state();
        agg.ingest_batch(&mut state, &batch).unwrap();
        let mut charge = MemoryReservation::new(None, "driver");
        let check = || {
            if expected == ErrorCode::Cancelled && runtime.bytes_spilled() > 0 {
                exn::bail!(ExecError::cancelled("cancel after first split write"));
            }
            Ok(())
        };
        let mut work = SpillWork::new(budget, &check);
        let err = spill
            .spill_driver_state(state, &mut charge, Some(&mut work))
            .unwrap_err();
        assert_eq!(err.code, expected, "{err}");
        assert_eq!(runtime.attempts.load(Ordering::Relaxed), writes);
        if writes == 2 {
            // The first write spent the entire budget even though its sibling failed.
            assert_eq!(
                work.record(1, 0, 0).unwrap_err().code,
                ErrorCode::MemoryLimitExceeded
            );
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn tight_headroom_partition_coalesces_compact_frames() {
    let pool = MemoryPool::new(16 << 20);
    let mut peer = MemoryReservation::new(Some(pool.clone()), "Peer");
    // Occupy 80% of a 16 MiB pool (leaving 3.2 MiB < limit/4, >= 2 MiB compact floor): compact
    // staging must still coalesce tiny slices instead of flooding one frame per slice.
    peer.try_grow(pool.limit_bytes() * 4 / 5).unwrap();
    let mut partition = StagedSpillPartition::new(Some(pool.clone()), 64, "Staging");
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let mut frames = 0usize;
    let mut total_rows = 0usize;
    for chunk in 0..16i64 {
        let vals: Vec<_> = (chunk * 64..(chunk + 1) * 64)
            .map(ScalarValue::Int64)
            .collect();
        let batch = RowVector::new(
            schema.clone(),
            vec![Vector::from_scalars(&DataType::Int64, &vals).unwrap()],
        )
        .unwrap();
        partition
            .push(batch, false, &mut |_, frame| {
                frames += 1;
                total_rows += frame.num_rows;
                Ok(())
            })
            .unwrap();
    }
    partition
        .flush(&mut |_, frame| {
            frames += 1;
            total_rows += frame.num_rows;
            Ok(())
        })
        .unwrap();
    assert_eq!(total_rows, 16 * 64);
    assert!(
        frames <= 4,
        "expected compact staging to coalesce 16x64-row slices into <=4 frames, got {frames}"
    );
    assert_eq!(pool.reserved_bytes(), peer.bytes());
}

#[test]
fn distinct_replay_checks_cancellation_before_reads_and_before_processing() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_vector::IoError;
    use goose_vector::SpillFileReader;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Cancel {
        BeforeReplay,
        BeforeAdmission,
        BeforeSecond,
        DuringRead,
        Never,
    }

    struct Frames {
        batch: RowVector,
        cancel: Cancel,
        flag: Arc<AtomicBool>,
        reads: Arc<AtomicUsize>,
    }

    impl SpillFileReader for Frames {
        fn num_batches(&self) -> usize {
            if self.cancel == Cancel::DuringRead {
                1
            } else {
                2
            }
        }

        fn read_working_bytes(&self, index: usize) -> Option<usize> {
            // The index lookup separates processing frame zero from admitting frame one.
            if index == 1 && matches!(self.cancel, Cancel::BeforeAdmission | Cancel::BeforeSecond) {
                self.flag.store(true, Ordering::Relaxed);
                if self.cancel == Cancel::BeforeAdmission {
                    return Some(2 << 20);
                }
            }
            Some(4096)
        }

        fn read_batch(&self, index: usize) -> exn::Result<RowVector, IoError> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            if index == 1 || self.cancel == Cancel::BeforeReplay {
                exn::bail!(IoError::data_corruption("unreadable spill frame"));
            }
            if self.cancel == Cancel::DuringRead {
                self.flag.store(true, Ordering::Relaxed);
            }
            Ok(self.batch.clone())
        }
    }

    let schema = Arc::new(Schema::new(vec![Field::new("x", DataType::Int64, false)]));
    let batch = RowVector::new(
        schema.clone(),
        vec![Vector::new_constant(ScalarValue::Int64(7), 1)],
    )
    .unwrap();
    let pool = MemoryPool::new(1 << 20);
    let exec = HashAggExec::new(
        vec![],
        &[goose_ir::count_distinct(col("x"))],
        &schema,
        HashAggMode::Single,
        schema.clone(),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));

    for finish_group in [false, true] {
        for (cancel, expected_reads, code) in [
            (Cancel::BeforeReplay, 0, ErrorCode::Cancelled),
            (Cancel::BeforeAdmission, 1, ErrorCode::Cancelled),
            (Cancel::BeforeSecond, 1, ErrorCode::Cancelled),
            (Cancel::DuringRead, 1, ErrorCode::Cancelled),
            (Cancel::Never, 2, ErrorCode::DataCorruption),
        ] {
            let flag = Arc::new(AtomicBool::new(cancel == Cancel::BeforeReplay));
            let reads = Arc::new(AtomicUsize::new(0));
            let reader = Frames {
                batch: batch.clone(),
                cancel,
                flag: flag.clone(),
                reads: reads.clone(),
            };
            let rows = reader.num_batches();
            let input = BatchStream::from_spill_reader(Box::new(reader), rows);
            let distinct = DistinctAggregation {
                exec: &exec,
                resources: goose_exec::test_utils::operators::distinct::SetResources {
                    pool: Some(pool.clone()),
                    spill: None,
                    metrics: OperatorMetrics::new_arc(),
                },
                batch_size: 1,
                cancelled: (!finish_group).then_some(flag.as_ref()),
                parent_cancelled: finish_group.then_some(flag.as_ref()),
            };
            let error = if finish_group {
                distinct.finish_group(&input, &[]).unwrap_err()
            } else {
                distinct.evaluate(input, 1).err().unwrap()
            };
            assert_eq!(error.code, code, "{cancel:?} finish_group={finish_group}");
            assert_eq!(reads.load(Ordering::Relaxed), expected_reads);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn distinct_evaluate_into_deduplicates_shared_string_slabs() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("c", DataType::Int64, false),
    ]));
    let n = 1_000usize;
    let keys: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("{i:06}_{}", "x".repeat(500))))
        .collect();
    let vals: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Utf8, &keys).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap();

    let probe_pool = MemoryPool::unbounded();
    let mut probe_buf = SpillableBatchBuffer::new(
        Some(probe_pool.clone()),
        None,
        OperatorMetrics::new_arc(),
        "Probe",
    );
    probe_buf.push(batch.clone()).unwrap();
    let input_bytes = probe_pool.reserved_bytes();
    drop(probe_buf);

    let pool = MemoryPool::unbounded();
    let mut in_buf = SpillableBatchBuffer::new(
        Some(pool.clone()),
        None,
        OperatorMetrics::new_arc(),
        "DistinctInput",
    );
    in_buf.push(batch.slice(0, n / 2)).unwrap();
    in_buf.push(batch.slice(n / 2, n - n / 2)).unwrap();
    let input = in_buf.finish().unwrap();

    let agg_expr = Expr::Aggregate {
        func: AggFunc::Count,
        args: vec![col("v")],
        distinct: true,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    };
    let exec = HashAggExec::new(
        vec![col("k")],
        &[agg_expr],
        &schema,
        HashAggMode::Single,
        out_schema,
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let distinct = DistinctAggregation {
        exec: &exec,
        resources: goose_exec::test_utils::operators::distinct::SetResources {
            pool: Some(pool.clone()),
            spill: None,
            metrics: OperatorMetrics::new_arc(),
        },
        batch_size: 1024,
        cancelled: None,
        parent_cancelled: None,
    };
    let out = distinct.evaluate(input, 1).unwrap().into_batches().unwrap();
    let total_rows: usize = out.iter().map(RowVector::active_rows).sum();
    assert_eq!(total_rows, n);
    let peak = pool.peak_bytes();
    assert!(
        peak < input_bytes * 2,
        "peak memory ({peak}) double-charged the shared string slab (input_bytes={input_bytes})"
    );
    drop(out);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn distinct_ordered_and_two_argument_aggregates_match_after_replay() {
    use goose_ir::SortExpr;

    let schema = Arc::new(
        Schema::new(vec![
            Field::new("x", DataType::Utf8, true),
            Field::new("y", DataType::Int64, true),
            Field::new("z", DataType::Float64, true),
            Field::new("w", DataType::Int64, true),
        ])
        .with_global_ids(),
    );
    let x = goose_ir::col_ref(schema.field(0));
    let y = goose_ir::col_ref(schema.field(1));
    let z = goose_ir::col_ref(schema.field(2));
    let w = goose_ir::col_ref(schema.field(3));
    let xs = ["b", "a", "", "b", "c", "a", "", "c"];
    let ys = [2i64, 1, 5, 2, 3, 0, 7, 3];
    let zs = [4.0, 2.0, 10.0, 4.0, 6.5, 1.0, 14.0, 6.5];
    let ws = [1i64, 1, 1, 1, 2, 3, 4, 5];
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &xs.iter()
                    .map(|x| {
                        if x.is_empty() {
                            ScalarValue::Null(DataType::Utf8)
                        } else {
                            ScalarValue::Utf8((*x).into())
                        }
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(&DataType::Int64, &ys.map(ScalarValue::Int64)).unwrap(),
            Vector::from_scalars(&DataType::Float64, &zs.map(ScalarValue::Float64)).unwrap(),
            Vector::from_scalars(&DataType::Int64, &ws.map(ScalarValue::Int64)).unwrap(),
        ],
    )
    .unwrap();
    let by_x = || vec![SortExpr::new(x.clone(), true, false)];
    let distinct = |func, args: Vec<Expr>, order_by, data_type| Expr::Aggregate {
        func,
        args,
        distinct: true,
        filter: None,
        order_by,
        data_type,
        ignore_nulls: false,
        limit: None,
    };
    let separator = goose_ir::lit(ScalarValue::Utf8(" | ".into()));
    let aggs = [
        distinct(
            AggFunc::ArrayAgg,
            vec![x.clone()],
            by_x(),
            DataType::Variant,
        ),
        distinct(
            AggFunc::StringAgg,
            vec![x.clone(), separator.clone()],
            by_x(),
            DataType::Utf8,
        ),
        distinct(
            AggFunc::StringAgg,
            vec![x.clone(), separator],
            vec![],
            DataType::Utf8,
        ),
        distinct(
            AggFunc::ArrayAgg,
            vec![x.clone()],
            vec![],
            DataType::Variant,
        ),
        distinct(
            AggFunc::ArgMin,
            vec![x.clone(), y.clone()],
            vec![],
            DataType::Utf8,
        ),
        distinct(AggFunc::ArgMax, vec![x, y.clone()], vec![], DataType::Utf8),
        distinct(AggFunc::Corr, vec![y, z], vec![], DataType::Float64),
        distinct(AggFunc::Median, vec![w.clone()], vec![], DataType::Float64),
        distinct(
            AggFunc::PercentileCont,
            vec![w, Expr::Literal(ScalarValue::Float64(0.5))],
            vec![],
            DataType::Float64,
        ),
    ];
    let out_schema = Arc::new(Schema::new(
        aggs.iter()
            .enumerate()
            .map(|(i, agg)| Field::new(format!("a{i}"), agg.get_type(), true))
            .collect(),
    ));
    let exec = HashAggExec::new(
        vec![],
        &aggs,
        &schema,
        HashAggMode::Single,
        out_schema,
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    // Pearson correlation of the six distinct (y, z) pairs (2, 4), (1, 2), (5, 10),
    // (3, 6.5), (0, 1) and (7, 14). The exact value rounds to 0.9975533869516168; the
    // moment accumulator lands one ULP above it, identically on every fixed merge path.
    let corr = 0.9975533869516169;
    let check = |row: &RowVector| {
        let json = |i: usize| match row.column(i).get_scalar(0) {
            ScalarValue::Variant(v) => v.to_json_string().replace(' ', ""),
            other => panic!("expected an array, got {other:?}"),
        };
        assert_eq!(json(0), r#"["a","b","c",null]"#);
        assert_eq!(
            row.column(1).get_scalar(0),
            ScalarValue::Utf8("a | b | c".into())
        );
        let ScalarValue::Utf8(unordered) = row.column(2).get_scalar(0) else {
            panic!("expected STRING_AGG text");
        };
        let mut parts = unordered.split(" | ").collect::<Vec<_>>();
        parts.sort_unstable();
        assert_eq!(parts, ["a", "b", "c"]);
        let mut values = json(3)
            .trim_matches(['[', ']'])
            .split(',')
            .map(str::to_owned)
            .collect::<Vec<_>>();
        values.sort_unstable();
        assert_eq!(values, [r#""a""#, r#""b""#, r#""c""#, "null"]);
        assert_eq!(row.column(4).get_scalar(0), ScalarValue::Utf8("a".into()));
        assert_eq!(
            row.column(5).get_scalar(0),
            ScalarValue::Null(DataType::Utf8)
        );
        let ScalarValue::Float64(got) = row.column(6).get_scalar(0) else {
            panic!("DISTINCT CORR must not be NULL");
        };
        assert_eq!(got, corr);
        assert_eq!(row.column(7).get_scalar(0), ScalarValue::Float64(3.0));
        assert_eq!(row.column(8).get_scalar(0), ScalarValue::Float64(3.0));
    };
    let pool = MemoryPool::unbounded();
    let input = || {
        let mut buffer = SpillableBatchBuffer::new(
            Some(pool.clone()),
            None,
            OperatorMetrics::new_arc(),
            "DistinctInput",
        );
        buffer.push(batch.slice(0, 3)).unwrap();
        buffer.push(batch.slice(3, 5)).unwrap();
        buffer.finish().unwrap()
    };
    let distinct = DistinctAggregation {
        exec: &exec,
        resources: goose_exec::test_utils::operators::distinct::SetResources {
            pool: Some(pool.clone()),
            spill: None,
            metrics: OperatorMetrics::new_arc(),
        },
        batch_size: 2,
        cancelled: None,
        parent_cancelled: None,
    };
    // One driver, merged driver states, and the external replay of the raw input.
    for drivers in [1, 2] {
        let out = distinct
            .evaluate(input(), drivers)
            .unwrap()
            .into_batches()
            .unwrap();
        assert_eq!(out.len(), 1);
        check(&out[0]);
    }
    check(&distinct.finish_group(&input(), &[]).unwrap());
    assert_eq!(pool.reserved_bytes(), 0);

    // An ORDER BY key outside the argument list has no single position per value.
    let ambiguous = Expr::Aggregate {
        func: AggFunc::ArrayAgg,
        args: vec![goose_ir::col_ref(schema.field(0))],
        distinct: true,
        filter: None,
        order_by: vec![SortExpr::new(
            goose_ir::col_ref(schema.field(1)),
            true,
            false,
        )],
        data_type: DataType::Variant,
        ignore_nulls: false,
        limit: None,
    };
    let err = goose_exec::test_utils::operators::hash_agg::AggSpec::from_expr(&ambiguous, &schema)
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert!(err.message.contains("ORDER BY"), "{err}");
}

#[test]
fn temporal_medians_match_grouped_replay() {
    use ScalarValue::Date32;
    use ScalarValue::Int32;
    use ScalarValue::Null;
    use ScalarValue::TimestampMicros;
    let date = DataType::Date32;
    let ts = DataType::TimestampMicros;
    let days = vec![
        Date32(0),
        Null(date.clone()),
        Date32(-1),
        Date32(7),
        Date32(1),
        Date32(3),
        Null(date.clone()),
        Null(date.clone()),
    ];
    let times = vec![
        TimestampMicros(i64::MIN),
        Null(ts.clone()),
        TimestampMicros(i64::MAX),
        TimestampMicros(i64::MAX),
        TimestampMicros(i64::MAX - 2),
        TimestampMicros(5),
        Null(ts.clone()),
        Null(ts.clone()),
    ];
    let batch = crate::unit::operators::batch(vec![
        (
            "k",
            DataType::Int32,
            [0, 0, 0, 1, 1, 1, 2, 2].map(Int32).to_vec(),
        ),
        ("d", date.clone(), days),
        ("t", ts.clone(), times),
    ]);
    let aggs = [("d", date.clone()), ("t", ts.clone())].map(|(name, data_type)| Expr::Aggregate {
        func: AggFunc::Median,
        args: vec![col(name)],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type,
        ignore_nulls: false,
        limit: None,
    });
    let exec = HashAggExec::new(
        vec![col("k")],
        &aggs,
        &batch.schema,
        HashAggMode::Single,
        batch.schema.clone(),
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let agg = DistinctAggregation {
        exec: &exec,
        resources: goose_exec::test_utils::operators::distinct::SetResources {
            pool: None,
            spill: None,
            metrics: OperatorMetrics::new_arc(),
        },
        batch_size: 4,
        cancelled: None,
        parent_cancelled: None,
    };
    let expected = [
        vec![Int32(0), Date32(-1), TimestampMicros(-1)],
        vec![Int32(1), Date32(3), TimestampMicros(i64::MAX - 2)],
        vec![Int32(2), Null(date), Null(ts)],
    ];
    let input = |range: std::ops::Range<usize>| {
        BatchStream::from_references(range.map(|row| batch.slice(row, 1)).collect())
    };
    for drivers in [1, 2] {
        let batches = agg
            .evaluate(input(0..batch.num_rows), drivers)
            .unwrap()
            .into_batches()
            .unwrap();
        let mut rows: Vec<_> = batches.iter().flat_map(super::rows_of).collect();
        rows.sort();
        assert_eq!(rows, expected);
    }
    // Replay each group through spill radix selection, including an empty input.
    for (k, range) in [(0, 0..3), (1, 3..6), (2, 6..8), (2, 0..0)] {
        let out = agg.finish_group(&input(range), &[Int32(k)]).unwrap();
        assert_eq!(out.get_row(0), expected[k as usize]);
    }
}

#[test]
fn wide_varlen_keys_pre_admit_without_false_rejection_on_duplicates() {
    use goose_exec::test_utils::operators::hash_agg::Ingest;

    // 256 KiB pool: smaller than a single 1,024-row batch of 512 B strings (~512 KiB).
    let pool = MemoryPool::new(256 * 1024);
    let schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Utf8, false),
        Field::new("k2", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("k1", DataType::Utf8, false),
        Field::new("k2", DataType::Utf8, false),
        Field::new("c", DataType::Int64, false),
    ]));
    let count_expr = Expr::Aggregate {
        func: AggFunc::Count,
        args: vec![],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    };
    let exec = HashAggExec::new(
        vec![col("k1"), col("k2")],
        &[count_expr],
        &schema,
        HashAggMode::Single,
        out_schema,
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));

    // 1. Unique wide batch (~512 KiB of strings) must be denied upfront BEFORE mutating `state` so
    //    callers can spill or subdivide without overflowing the 256 KiB pool.
    let n = 1024usize;
    let unique_k1: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("k1_{i:06}_{}", "a".repeat(380))))
        .collect();
    let unique_k2: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("k2_{i:06}_{}", "b".repeat(120))))
        .collect();
    let vals = vec![ScalarValue::Int64(1); n];
    let unique_batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Utf8, &unique_k1).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &unique_k2).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap();
    let mut state = exec.new_driver_state();
    let mut reservation = MemoryReservation::new(Some(pool.clone()), "VarlenAdmitTest");
    let outcome = exec
        .try_ingest_batch(
            &mut state,
            &unique_batch,
            false,
            false,
            false,
            Some(&mut reservation),
        )
        .unwrap();
    assert!(
        matches!(outcome, Ingest::Denied(ref e) if e.code == ErrorCode::MemoryLimitExceeded),
        "oversized unique varlen batch must be denied before allocating into RowTupleStore"
    );
    assert!(
        !state.has_groups(),
        "denied varlen batch must leave state untouched"
    );

    // 2. Duplicate-heavy wide batch (same 1,024 rows of 512 B strings, only 4 distinct keys = ~2
    //    KiB real state) must still succeed without false MemoryLimitExceeded.
    let dup_k1: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("k1_{:06}_{}", i % 4, "a".repeat(380))))
        .collect();
    let dup_k2: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Utf8(format!("k2_{:06}_{}", i % 4, "b".repeat(120))))
        .collect();
    let dup_batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Utf8, &dup_k1).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &dup_k2).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap();
    let outcome = exec
        .try_ingest_batch(
            &mut state,
            &dup_batch,
            false,
            false,
            false,
            Some(&mut reservation),
        )
        .unwrap();
    assert!(matches!(outcome, Ingest::Applied));
    state.charge_to(&mut reservation).unwrap();
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    drop(state);
    drop(reservation);
    assert_eq!(pool.reserved_bytes(), 0);

    // 3. Multi-column Constant, Dictionary, and Variant wide keys must all be counted per active
    //    row (not collapsed to 1 row / dict.values.len() or misclassified as adoptable).
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let id_vec = Vector::from_scalars(&DataType::Int64, &ids).unwrap();
    let const_wide = Vector::new_constant(ScalarValue::Utf8("c".repeat(512)), n);
    let dict_vals = Vector::from_scalars(
        &DataType::Utf8,
        &(0..4)
            .map(|i| ScalarValue::Utf8(format!("d{i}_{}", "d".repeat(512))))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let dict_indices = goose_vector::AlignedBuffer::from_slice(
        &(0..n).map(|i| (i % 4) as u32).collect::<Vec<_>>(),
    );
    let dict_wide = Vector::from_dictionary(dict_indices, dict_vals, None).unwrap();
    let variant_scalars: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Variant(
                goose_ir::variant::parse_json(&format!(r#"{{"i":{i},"p":"{}"}}"#, "v".repeat(480)))
                    .unwrap(),
            )
        })
        .collect();
    let variant_wide = Vector::from_scalars(&DataType::Variant, &variant_scalars).unwrap();

    for (label, dt, col_vec) in [
        ("multi_col_constant", DataType::Utf8, const_wide),
        ("multi_col_dictionary", DataType::Utf8, dict_wide),
        ("multi_col_variant", DataType::Variant, variant_wide),
    ] {
        let s = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", dt.clone(), false),
        ]));
        let out_s = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("k", dt, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let ex = HashAggExec::new(
            vec![col("id"), col("k")],
            &[Expr::Aggregate {
                func: AggFunc::Count,
                args: vec![],
                distinct: false,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            }],
            &s,
            HashAggMode::Single,
            out_s,
            4,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        let b = RowVector::new(s, vec![id_vec.clone(), col_vec]).unwrap();
        let mut st = ex.new_driver_state();
        let mut res = MemoryReservation::new(Some(pool.clone()), "VarlenMultiColTest");
        let outcome = ex
            .try_ingest_batch(&mut st, &b, false, false, false, Some(&mut res))
            .unwrap();
        assert!(
            matches!(outcome, Ingest::Denied(ref e) if e.code == ErrorCode::MemoryLimitExceeded),
            "{label}: oversized multi-column batch must be denied upfront"
        );
        assert!(
            !st.has_groups(),
            "{label}: denied batch must leave state untouched"
        );
        drop(st);
        drop(res);
    }
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn perfect_probe_denial_preserves_state_for_retry() {
    use goose_exec::test_utils::operators::hash_agg::DriverAggState;
    use goose_exec::test_utils::operators::hash_agg::Ingest;
    use goose_exec::test_utils::operators::hash_agg::perfect::PerfectAggState;
    use goose_exec::test_utils::operators::hash_agg::perfect::PerfectDomainSpec;

    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Boolean, false),
        Field::new("b", DataType::Boolean, false),
    ]));
    let batch = RowVector::new(
        schema.clone(),
        vec![Vector::new_constant(ScalarValue::Boolean(true), 4096); 2],
    )
    .unwrap();
    // Each u32 probe array fits separately. The pair needs 32 KiB.
    let pool = MemoryPool::new(24 * 1024);
    let exec = HashAggExec::new(
        vec![col("a"), col("b")],
        &[],
        &schema,
        HashAggMode::Single,
        schema.clone(),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let domain = PerfectDomainSpec::from_static_bounds(&exec.key_types, &[None, None]).unwrap();
    let mut state = DriverAggState::Perfect(Box::new(PerfectAggState::new(
        domain,
        vec![None, None],
        exec.agg_specs.clone(),
    )));
    let mut charge = MemoryReservation::new(Some(pool.clone()), "PerfectProbe");
    state.charge_to(&mut charge).unwrap();
    let before = state.approx_memory_bytes();
    let selected = (0..4096).step_by(2).collect::<Vec<_>>();
    let sparse =
        batch
            .clone()
            .with_selection(goose_vector::SelectivityVector::from_sorted_u32_indices(
                4096, &selected,
            ));
    for (input, fits) in [
        (&batch, false),
        (&sparse, false),
        (&sparse.slice(0, 2048), true),
    ] {
        let result = exec
            .try_ingest_batch(&mut state, input, false, false, false, Some(&mut charge))
            .unwrap();
        assert_eq!(matches!(result, Ingest::Applied), fits);
        assert_eq!(state.has_groups(), fits);
        if !fits {
            assert_eq!(state.approx_memory_bytes(), before);
            assert_eq!(charge.bytes(), before);
        }
    }
    drop(state);
    drop(charge);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn perfect_estimated_bytes_denial_releases_probe_for_binary_split_retry() {
    use goose_exec::test_utils::operators::hash_agg::DriverAggState;
    use goose_exec::test_utils::operators::hash_agg::Ingest;
    use goose_exec::test_utils::operators::hash_agg::perfect::PerfectAggState;
    use goose_exec::test_utils::operators::hash_agg::perfect::PerfectDomainSpec;

    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int8, false),
        Field::new("b", DataType::Boolean, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let a_vals: Vec<ScalarValue> = (0..4096)
        .map(|i| ScalarValue::Int8((i % 256) as i8))
        .collect();
    let b_vals: Vec<ScalarValue> = (0..4096)
        .map(|i| ScalarValue::Boolean(i % 2 == 0))
        .collect();
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int8, &a_vals).unwrap(),
            Vector::from_scalars(&DataType::Boolean, &b_vals).unwrap(),
            Vector::new_constant(ScalarValue::Int64(1), 4096),
        ],
    )
    .unwrap();
    let aggs: Vec<Expr> = (0..64)
        .map(|_| Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![col("v")],
            order_by: vec![],
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Int64,
        })
        .collect();
    let mut out_fields = vec![
        Field::new("a", DataType::Int8, false),
        Field::new("b", DataType::Boolean, false),
    ];
    for i in 0..64 {
        out_fields.push(Field::new(format!("s{i}"), DataType::Int64, true));
    }
    let out_schema = Arc::new(Schema::new(out_fields));
    // 36 KiB fits `reserve_probe(4096)` (~32 KiB) + domain (~3 KiB), but denies
    // `estimated_bytes_after_packed_slots` (~888 KiB). After denial, probe buffers MUST be
    // released so a smaller 16-row slice (~21 KiB) succeeds instead of starving to OOM.
    let pool = MemoryPool::new(36 * 1024);
    let exec = HashAggExec::new(
        vec![col("a"), col("b")],
        &aggs,
        &schema,
        HashAggMode::Single,
        out_schema,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let domain = PerfectDomainSpec::from_static_bounds(&exec.key_types, &[None, None]).unwrap();
    let mut state = DriverAggState::Perfect(Box::new(PerfectAggState::new(
        domain,
        vec![None, None],
        exec.agg_specs.clone(),
    )));
    let mut charge = MemoryReservation::new(Some(pool.clone()), "PerfectProbeRetry");
    state.charge_to(&mut charge).unwrap();
    let before = state.approx_memory_bytes();

    let denied = exec
        .try_ingest_batch(&mut state, &batch, false, false, false, Some(&mut charge))
        .unwrap();
    assert!(matches!(denied, Ingest::Denied(_)));
    assert_eq!(state.approx_memory_bytes(), before);
    assert_eq!(charge.bytes(), before);

    let applied = exec
        .try_ingest_batch(
            &mut state,
            &batch.slice(0, 16),
            false,
            false,
            false,
            Some(&mut charge),
        )
        .unwrap();
    assert!(
        matches!(applied, Ingest::Applied),
        "smaller binary-split retry must succeed once denied probe buffers are released"
    );
    drop(state);
    drop(charge);
    assert_eq!(pool.reserved_bytes(), 0);
}
