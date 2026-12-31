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

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionProfile;
use goose_exec::FastPathSwitches;
use goose_exec::MemoryPool;
use goose_exec::OperatorMetrics;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan_stream;
use goose_exec::planner::BuildSide;
use goose_exec::test_utils::operators::filter::FilterOp;
use goose_exec::test_utils::operators::hash_join::HashJoinTable;
use goose_exec::test_utils::operators::hash_join::spill;
use goose_exec::test_utils::operators::project::ProjectOp;
use goose_exec::test_utils::primitives::lane_ir::LaneLowerer;
use goose_io::DiskSpillRuntime;
use goose_ir::BinaryOp;
use goose_ir::DataType as D;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::JoinType;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::binary;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_session::SessionContext;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

fn vector(dt: D, values: impl Iterator<Item = V>) -> Vector {
    Vector::from_scalars(&dt, &values.collect::<Vec<_>>()).unwrap()
}

fn check_pool(pool: &MemoryPool) {
    assert!(pool.peak_bytes() <= pool.limit_bytes());
    assert_eq!(pool.reserved_bytes(), 0);
}

fn run(ctx: &SessionContext, plan: &PhysicalPlan, limit: usize) -> (Vec<Vec<V>>, ExecutionProfile) {
    let dir = tempfile::tempdir().unwrap();
    let pool = MemoryPool::new(limit);
    let exec = ExecutionContext::local(ctx.config(), ctx.catalog())
        .with_memory_pool(pool.clone())
        .with_spill_runtime(Arc::new(DiskSpillRuntime::new(dir.path().to_owned())));
    let mut stream = execute_physical_plan_stream(plan, &exec).unwrap();
    let mut rows = Vec::new();
    for batch in stream.by_ref() {
        let b = batch.unwrap();
        rows.extend(b.active_indices().map(|i| b.get_row(i)));
    }
    let profile = stream.profile().unwrap().clone();
    drop(stream);
    check_pool(&pool);
    (rows, profile)
}

fn sql(ctx: &SessionContext, query: &str, limit: usize) -> (Vec<Vec<V>>, ExecutionProfile) {
    let logical = ctx.query_logical_plan(query).unwrap();
    let plan = ctx.physical_query_plan(&logical).unwrap();
    run(ctx, &plan, limit)
}

#[test]
fn decimal_cast_rounds_once() {
    let global = GlobalContext::isolated()
        .env("GOOSE_EXEC_PRIMITIVES", "1")
        .build();
    let _guard = global.enter();
    for (raw, scale) in [
        (-5_629_499_534_213_119_375_i128, 4),
        (1, 30),
        (12_345_678_901_234_567_890_123_456_789_012_345_678, 30),
    ] {
        let dt = D::Decimal(38, scale);
        let schema = Schema::new(vec![Field::new("v", dt.clone(), false)]);
        let v = vector(dt, (0..129).map(|_| V::Decimal128(raw, 38, scale)));
        let batch = RowVector::new(Arc::new(schema.clone()), vec![v]).unwrap();
        let mut ctx = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(1)
                .with_batch_size(65),
        );
        ctx.register_memory("t", schema, vec![batch]);
        let expected = goose_ir::decimal::to_f64(raw, scale);
        let (rows, _) = sql(&ctx, "SELECT CAST(v AS DOUBLE) FROM t", 1 << 20);
        assert_eq!(rows, vec![vec![V::Float64(expected)]; 129]);
        let (delta, _) = sql(
            &ctx,
            "SELECT AVG(v) - CAST(MAX(v) AS DOUBLE) FROM t",
            1 << 20,
        );
        assert_eq!(delta, [vec![V::Float64(0.0)]]);
    }
}

#[test]
fn selected_tiles_mask_division_and_overflow() {
    let n = 259;
    let raw = -5_629_499_534_213_119_375_i128;
    let dt = D::Decimal(38, 4);
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", dt.clone(), false),
        Field::new("d", D::Int64, false),
        Field::new("c", D::Int64, false),
    ]));
    let codes: Vec<_> = (0..n).map(|i| (i % 3) as u32).collect();
    let d = Vector::Dictionary(DictionaryVector {
        values: Arc::new(vector(D::Int64, [0, 2, i64::MAX].into_iter().map(V::Int64)).to_flat()),
        indices: AlignedBuffer::from_slice(&codes),
        nulls: None,
    });
    let batch = RowVector::new(
        schema.clone(),
        vec![
            vector(
                dt,
                (0..n).map(|i| V::Decimal128(if i % 5 == 0 { 0 } else { raw }, 38, 4)),
            ),
            d,
            Vector::new_constant(V::Int64(6), n),
        ],
    )
    .unwrap();
    let col = |i| col_ref(schema.field(i));
    let x = cast(col(0), D::Float64);
    let exact = goose_ir::decimal::to_f64(raw, 4);
    let pred = x.clone().eq(lit(exact)).and(col(1).eq(lit(2_i64)));
    let exprs = vec![x, binary(col(2), BinaryOp::IntDiv, col(1)), col(1) + col(2)];
    LaneLowerer::new(&schema)
        .lower_filter(&pred, &schema)
        .unwrap();
    LaneLowerer::new(&schema)
        .lower_project(&exprs, &schema)
        .unwrap();
    let filter = FilterOp::new_compiled(pred, &schema, 0.0, OperatorMetrics::new_arc());
    let output = Arc::new(Schema::new(vec![
        Field::new("x", D::Float64, false),
        Field::new("q", D::Int64, false),
        Field::new("s", D::Int64, false),
    ]));
    let project = ProjectOp::new_compiled(exprs, &schema, output, OperatorMetrics::new_arc());
    for stride in [1, 2, 7] {
        let mask: Vec<_> = (0..n).map(|i| i % stride == 0).collect();
        let selected = batch
            .clone()
            .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&mask)));
        let expected: Vec<_> = (0..n)
            .filter(|&i| mask[i] && i % 5 != 0 && i % 3 == 1)
            .collect();
        for enabled in ["0", "1"] {
            let global = GlobalContext::isolated()
                .env("GOOSE_EXEC_PRIMITIVES", enabled)
                .build();
            let _guard = global.enter();
            let filtered = filter.process(selected.clone()).unwrap().unwrap();
            assert_eq!(filtered.active_indices().collect::<Vec<_>>(), expected);
            let out = project.process(filtered).unwrap();
            assert_eq!(out.active_rows(), expected.len());
            for i in out.active_indices() {
                assert_eq!(
                    out.get_row(i),
                    [V::Float64(exact), V::Int64(3), V::Int64(8)]
                );
            }
        }
    }
}

const JOINS: [JoinType; 6] = [
    JoinType::Inner,
    JoinType::Left,
    JoinType::Right,
    JoinType::Full,
    JoinType::LeftSemi,
    JoinType::LeftAnti,
];

#[test]
fn join_multisets_preserve_residual_misses() {
    let ctx = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(1)
            .with_batch_size(2),
    );
    let side = |key, id| {
        Schema::new(vec![
            Field::new(key, D::Float64, true),
            Field::new(id, D::Int64, false),
        ])
        .with_global_ids()
    };
    let l = side("lk", "li");
    let r = side("rk", "ri");
    let key = |s: &Schema| col_ref(s.field(0));
    let input = |s: &Schema, sorted| {
        let rows = [
            Some(-0.0),
            Some(0.0),
            Some(f64::NAN),
            Some(-f64::NAN),
            None,
            Some(7.0),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, v)| {
            vec![
                v.map_or(V::Null(D::Float64), V::Float64),
                V::Int64(i as i64),
            ]
        })
        .collect();
        let plan = PhysicalPlan::Values {
            schema: s.clone(),
            rows,
        };
        Box::new(if sorted {
            PhysicalPlan::Sort {
                input: Box::new(plan),
                exprs: vec![SortExpr::new(key(s), true, false)],
            }
        } else {
            plan
        })
    };
    let residual = (col_ref(l.field(1)) + col_ref(r.field(1))).lt(lit(10_i64));
    for kind in JOINS {
        let one_side = matches!(kind, JoinType::LeftSemi | JoinType::LeftAnti);
        let mut reference = None;
        for path in ["HashJoinExec", "SortMergeJoinExec", "IEJoinExec"] {
            let merge = path == "SortMergeJoinExec";
            let interval = path == "IEJoinExec";
            let filter = if interval {
                key(&l)
                    .gte(key(&r))
                    .and(key(&l).lte(key(&r)))
                    .and(residual.clone())
            } else {
                residual.clone()
            };
            let plan = PhysicalPlan::HashJoin {
                left: input(&l, merge),
                right: input(&r, merge),
                build_side: BuildSide::Right,
                on: vec![(key(&l), key(&r))],
                null_equals_null: vec![false],
                join_type: kind,
                filter: Some(filter),
                output_projection: None,
                schema: if one_side { l.clone() } else { l.merge(&r) },
            };
            let (mut rows, p) = run(&ctx, &plan, 512 << 10);
            // Right and full interval joins use the hash fallback.
            let op = if interval && matches!(kind, JoinType::Right | JoinType::Full) {
                "HashJoinExec"
            } else {
                path
            };
            assert!(
                p.format_tree().contains(op),
                "{kind:?} {op} {}",
                p.format_tree()
            );
            rows.sort();
            assert_eq!(
                rows.len(),
                match kind {
                    JoinType::LeftAnti => 2,
                    JoinType::Left | JoinType::Right => 10,
                    JoinType::Full => 12,
                    JoinType::LeftSemi => 4,
                    _ => 8,
                }
            );
            assert_eq!(
                &rows,
                reference.get_or_insert_with(|| rows.clone()),
                "{kind:?} {path}"
            );
        }
    }
}

#[test]
fn salted_bloom_and_two_level_grace_agree() {
    let side = |a, b| {
        Arc::new(Schema::new(vec![
            Field::new(a, D::Int64, false),
            Field::new(b, D::Int64, false),
        ]))
    };
    let left = side("a", "b");
    let right = side("x", "y");
    let data = |s: &Arc<Schema>, n, probe| {
        RowVector::new(
            s.clone(),
            vec![
                vector(D::Int64, (0..n).map(|i| V::Int64(i % 10000))),
                vector(
                    D::Int64,
                    (0..n).map(|i| V::Int64((i + i64::from(probe && i % 4 != 0)) % 10000)),
                ),
            ],
        )
        .unwrap()
    };
    let build = data(&right, 30000, false);
    let probe = data(&left, 2048, true);
    let keys = |s: &Schema| s.fields.iter().map(col_ref).collect::<Vec<_>>();
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(DiskSpillRuntime::new(dir.path().to_owned()));
    let write = |batch: &RowVector, name: &str| {
        let mut writer = runtime.create_spill_file(name).unwrap();
        for i in (0..batch.num_rows).step_by(256) {
            writer
                .write_batch(&batch.slice(i, 256.min(batch.num_rows - i)))
                .unwrap();
        }
        writer.finish().unwrap()
    };
    for kind in JOINS {
        let schema = if matches!(kind, JoinType::LeftSemi | JoinType::LeftAnti) {
            left.clone()
        } else {
            Arc::new(left.merge(&right))
        };
        let pool = MemoryPool::new(16 << 20);
        let fast_paths = goose_exec::FastPathSwitches::default();
        let table = HashJoinTable::build_with_spec(
            vec![build.clone()],
            goose_exec::test_utils::operators::hash_join::HashJoinBuildSpec {
                build_schema: right.clone(),
                build_key_exprs: &keys(&right),
                join_type: kind,
                right_output_indices: None,
                metrics: OperatorMetrics::new_arc(),
                drivers: 2,
                memory_pool: Some(pool.clone()),
                null_equals_null: &[false, false],
                fast_paths: &fast_paths,
            },
            None,
        )
        .unwrap();
        assert!(!table.index.as_ref().unwrap().salted_directory().is_empty());
        let out = table
            .probe(&probe, &keys(&left), None, &schema, None)
            .unwrap()
            .unwrap();
        let bloom = table.composite_bloom().unwrap();
        assert!(bloom.probes_passed() < bloom.probes_seen());
        let mut expected: Vec<_> = out.active_indices().map(|i| out.get_row(i)).collect();
        table
            .for_each_unmatched_right(
                &left,
                &schema,
                None,
                256,
                || Ok(()),
                |b| {
                    expected.extend(b.active_indices().map(|i| b.get_row(i)));
                    Ok(())
                },
            )
            .unwrap();
        expected.sort();
        if kind == JoinType::Inner {
            assert_eq!(expected.len(), 512 * 3);
        }
        drop(table);
        check_pool(&pool);

        let source = spill::GraceSource {
            partitions: vec![],
            join_type: kind,
            probe_schema: left.clone(),
            build_schema: right.clone(),
            output_schema: schema,
            probe_keys: keys(&left).into(),
            build_keys: keys(&right).into(),
            null_equals_null: vec![false, false],
            residual_filter: None,
            output_projection: None,
            subquery_facts: None,
            metrics: OperatorMetrics::new_arc(),
            spill_runtime: runtime.clone(),
        };
        let tight = MemoryPool::new(480 << 10);
        let host = goose_ir::GlobalContext::current();
        let params = spill::GraceJoinParams {
            plan: &source,
            host: Arc::clone(&host),
            batch_size: 256,
            drivers: 1,
            memory_pool: Some(tight.clone()),
            cancelled: None,
            parent_cancelled: None,
            fast_paths: &FastPathSwitches::default(),
        };
        let mut actual = Vec::new();
        spill::reset_level2_in_memory_join_count(&host);
        spill::execute_single_partition(
            Some(write(&build, "build")),
            Some(write(&probe, "probe")),
            0,
            false,
            &params,
            &mut |b| {
                actual.extend(b.active_indices().map(|i| b.get_row(i)));
                Ok(())
            },
        )
        .unwrap();
        assert!(spill::level2_in_memory_join_count(&host) > 1);
        actual.sort();
        assert_eq!(actual, expected);
        check_pool(&tight);
    }
}

#[test]
fn window_average_at_clipped_frame_edges() {
    let ctx = SessionContext::new();
    let bounds = [
        "UNBOUNDED PRECEDING",
        "1 PRECEDING",
        "CURRENT ROW",
        "1 FOLLOWING",
        "UNBOUNDED FOLLOWING",
    ];
    for unit in ["ROWS", "RANGE"] {
        for start in 0..4 {
            for end in start.max(1)..5 {
                let frame = format!(
                    "ORDER BY i {unit} BETWEEN {} AND {}",
                    bounds[start], bounds[end]
                );
                let query = format!(
                    "SELECT i, AVG(x) OVER ({frame}), AVG(v) OVER ({frame})
                    FROM (SELECT i, x, CAST('-562949953421311.9375' AS DECIMAL(38,4)) v
                    FROM (VALUES (1,9007199254740993),(2,2),(3,0)) t(i,x)) w ORDER BY i"
                );
                let (rows, _) = sql(&ctx, &query, 512 << 10);
                assert_eq!(rows.len(), 3);
                for (i, row) in rows.iter().enumerate() {
                    let lo = [0, i.saturating_sub(1), i, i + 1][start];
                    let hi = [0, i, i + 1, (i + 2).min(3), 3][end];
                    if lo == hi {
                        assert!(row[1].is_null() && row[2].is_null(), "{frame}");
                        continue;
                    }
                    let mean = match (lo, hi) {
                        (0, 1) => 9007199254740992.0,
                        (0, 2) => 4503599627370498.0,
                        (0, 3) => 3002399751580331.5,
                        (1, 2) => 2.0,
                        (1, 3) => 1.0,
                        (2, 3) => 0.0,
                        _ => unreachable!(),
                    };
                    assert_eq!(
                        row[1..],
                        [V::Float64(mean), V::Float64(-562949953421311.94)],
                        "{frame} at {i}"
                    );
                }
            }
        }
    }
}

#[test]
fn ordered_groups_topn_and_spilled_frames() {
    let schema = Schema::new(vec![
        Field::new("k", D::Int64, false),
        Field::new("i", D::Int64, false),
    ])
    .with_global_ids();
    let mut ctx = SessionContext::with_config(
        ExecutionConfig::default()
            .with_num_drivers(2)
            .with_batch_size(128),
    );
    let batches = (0..128)
        .map(|chunk| {
            let ids = chunk * 256..(chunk + 1) * 256;
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    vector(D::Int64, ids.clone().map(|i| V::Int64(i % 32))),
                    vector(D::Int64, ids.map(V::Int64)),
                ],
            )
            .unwrap()
        })
        .collect();
    ctx.register_memory("t", schema.clone(), batches);
    let order = "SELECT k, i FROM t ORDER BY k, i DESC";
    let limit = 512 << 10;
    let (sorted, p) = sql(&ctx, order, limit);
    assert!(p.aggregate_spilled_bytes() > 0);
    assert_eq!(sorted.len(), 32768);
    let (top, p) = sql(&ctx, &format!("{order} LIMIT 91"), limit);
    assert!(p.format_tree().contains("TopNExec"), "{}", p.format_tree());
    assert_eq!(top, sorted[..91]);

    let (frames, p) = sql(&ctx,
        "SELECT i, FIRST_VALUE(NULLIF(i, 0)) IGNORE NULLS OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING),
        LAST_VALUE(NULLIF(i, 0)) IGNORE NULLS OVER (ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) FROM t",limit);
    assert!(p.aggregate_spilled_bytes() > 0);
    assert_eq!(frames.len(), sorted.len());
    for row in frames {
        let V::Int64(i) = row[0] else {
            panic!("expected integer row id")
        };
        assert_eq!(
            row[1..],
            [V::Int64((i - 1).max(1)), V::Int64((i + 1).min(32767))]
        );
    }

    let key = col_ref(schema.field(0));
    let plan = PhysicalPlan::HashAgg {
        input: Box::new(PhysicalPlan::Sort {
            input: Box::new(PhysicalPlan::Scan {
                spec: goose_ir::TableScanSpec::new("t", schema.clone()),
            }),
            exprs: vec![SortExpr::new(key.clone(), true, false)],
        }),
        group_exprs: vec![key],
        aggr_exprs: vec![goose_ir::count_star()],
        mode: goose_exec::HashAggMode::Single,
        default_key_positions: vec![],
        default_groups: vec![],
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("n", D::Int64, false),
        ]),
    };
    let (groups, p) = run(&ctx, &plan, limit);
    assert!(
        p.format_tree().contains("OrderedAggExec"),
        "{}",
        p.format_tree()
    );
    assert_eq!(
        groups,
        (0..32)
            .map(|k| vec![V::Int64(k), V::Int64(1024)])
            .collect::<Vec<_>>()
    );
}
