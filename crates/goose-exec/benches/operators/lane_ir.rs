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

//! Checked DAG lowering, CPU tile execution, projection and grouped aggregation.
//! Validate register, column and grouped results before timing.

use std::collections::HashSet;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::hint::black_box;
use std::sync::Arc;

use divan::Bencher;
use divan::counter::ItemsCount;
use goose_exec::MemoryPool;
use goose_exec::expr_compile::CompiledProgram;
use goose_exec::expr_compile::ExprCompiler;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::project::ProjectOp;
use goose_exec::test_utils::operators::project::eval_lane_outputs;
use goose_exec::test_utils::primitives::lane_ir::LaneLowerer;
use goose_exec::test_utils::primitives::lane_ir::LaneProgram;
use goose_exec::test_utils::primitives::lane_ir::Reg;
use goose_exec::test_utils::primitives::lane_ir::TILE_LANES;
use goose_exec::test_utils::primitives::lane_ir::TileRegisterFile;
use goose_exec::test_utils::primitives::lane_ir::eval_tile;
use goose_exec::test_utils::primitives::span::HostBatchView;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_vector::AlignedBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;
use goose_vector::eval_memory::EvalMemoryScope;

#[derive(Clone, Copy, Debug)]
enum Case {
    Dense,
    Shared,
    Filter,
    Gather,
    Dictionary,
    Guard,
    Ratio,
    Decimal,
}

const CASES: [Case; 8] = [
    Case::Dense,
    Case::Shared,
    Case::Filter,
    Case::Gather,
    Case::Dictionary,
    Case::Guard,
    Case::Ratio,
    Case::Decimal,
];

fn default_rows() -> usize {
    if super::smoke() { TILE_LANES + 1 } else { 4096 }
}

fn input(case: Case, nullable: bool, n: usize) -> (RowVector, Option<Expr>, Expr) {
    let (a, b) = match case {
        Case::Decimal => (DataType::Decimal(12, 2), DataType::Decimal(10, 1)),
        _ => (DataType::Int64, DataType::Int64),
    };
    let schema = Arc::new(Schema::from_fields([
        Field::new("x", a, nullable),
        Field::new("y", b, false),
    ]));
    // Vary both inputs even when Gather reads every eighth row.
    let code = |row: usize| ((row + row / 8) % 8) as u32;
    let column = |slot| {
        let ty = &schema.field(slot).data_type;
        let values: Vec<_> = (0..n)
            .map(|row| {
                if nullable && slot == 0 && row % 17 == 8 {
                    return ScalarValue::Null(ty.clone());
                }
                let value = if slot == 0 {
                    (row * 43 % 1024) as i64 - 512
                } else {
                    i64::from(code(row))
                };
                match ty {
                    DataType::Decimal(p, s) => ScalarValue::Decimal128(i128::from(value), *p, *s),
                    _ => ScalarValue::Int64(value),
                }
            })
            .collect();
        Vector::from_scalars(ty, &values).unwrap()
    };
    let rhs = if matches!(case, Case::Dictionary) {
        Vector::from_dictionary(AlignedBuffer::from_fn(n, code), column(1).slice(0, 8), None)
            .unwrap()
    } else {
        column(1)
    };
    let mut batch = RowVector::new(schema.clone(), vec![column(0), rhs]).unwrap();
    if matches!(case, Case::Gather) {
        let rows = (0..n as u32).step_by(8).collect::<Vec<_>>();
        batch = batch.with_selection(SelectivityVector::from_sorted_u32_indices(n, &rows));
    }
    let x = col_ref(schema.field(0));
    let y = col_ref(schema.field(1));
    let filter = matches!(case, Case::Filter).then(|| y.clone().lt(lit(2i64)));
    let output = match case {
        Case::Shared => {
            let s = x + y;
            s.clone() * s.clone() + s
        }
        Case::Guard => Expr::Case {
            operand: None,
            when_then: vec![(y.clone().lt(lit(1i64)), lit(-1i64))],
            else_expr: Some(Box::new(binary(x, BinaryOp::IntDiv, y))),
            data_type: DataType::Int64,
        },
        Case::Ratio => binary(x + lit(1i64 << 54), BinaryOp::Div, y + lit(1i64)),
        _ => x + y,
    };
    (batch, filter, output)
}

fn lower_program(
    schema: &Schema,
    filter: Option<&CompiledProgram>,
    output: &CompiledProgram,
) -> (LaneProgram, Reg) {
    let mut lowerer = LaneLowerer::new(schema);
    let result = lowerer
        .lower_checked(schema, filter, output)
        .expect("expected a lane program");
    (lowerer.finish(), result.reg)
}

fn bind(case: Case) -> (RowVector, Option<CompiledProgram>, CompiledProgram) {
    let (batch, filter, expr) = input(case, true, default_rows());
    let schema = &batch.schema;
    let predicate = filter
        .as_ref()
        .map(|p| ExprCompiler::compile_filter(p, schema, None).unwrap());
    let output = ExprCompiler::compile_one(&expr, schema, None).unwrap();
    (batch, predicate, output)
}

// Gather and Dictionary use the same checked expression as Dense.
#[divan::bench(args = [Case::Dense, Case::Shared, Case::Filter, Case::Guard, Case::Ratio, Case::Decimal], sample_count = 25)]
fn lower(bencher: Bencher, case: Case) {
    let (batch, predicate, output) = bind(case);
    bencher.bench_local(|| lower_program(&batch.schema, predicate.as_ref(), &output));
}

#[divan::bench(args = CASES, sample_count = 25)]
fn eval_tile_batch(bencher: Bencher, case: Case) {
    let (batch, predicate, output) = bind(case);
    let schema = &batch.schema;
    let (program, reg) = lower_program(schema, predicate.as_ref(), &output);
    let view = HostBatchView::from_row_vector(&batch, Some(&program.used_cols)).unwrap();
    if matches!(case, Case::Dictionary) {
        assert!(view.cols_slice()[1].is_dictionary());
    }
    let mut regs = TileRegisterFile::for_program(&program);
    let active = predicate.as_ref().map(|p| p.eval_filter(&batch).unwrap());
    let expected = output
        .eval_one(&batch, active.as_ref().or(batch.selection.as_ref()))
        .unwrap();
    let rows = batch.active_rows();
    assert_eq!(view.active_len() as usize, rows);
    let eval = |base, regs: &mut TileRegisterFile| {
        let len = TILE_LANES.min(rows - base);
        // SAFETY: batch and view outlive this loop. The lowerer emits no stores,
        // and every input lane is in the active row range of the view.
        let tile = unsafe {
            eval_tile(
                &program,
                view.cols_slice(),
                &mut [],
                view.sel_slice(),
                base,
                len,
                regs,
            )
        };
        assert_eq!(tile.error_mask, 0);
        tile.active_mask
    };
    let mut checksum = DefaultHasher::new();
    let r = usize::from(reg.0);
    let mut indices = batch.active_indices();
    for base in (0..rows).step_by(TILE_LANES) {
        let mask = eval(base, &mut regs);
        let mut expected_mask = 0;
        for (i, row) in indices.by_ref().take(TILE_LANES).enumerate() {
            if active.as_ref().is_some_and(|s| !s.is_selected(row)) {
                continue;
            }
            expected_mask |= 1 << i;
            let value = expected.get_scalar(row);
            assert_eq!(regs.valid[r] & (1 << i) != 0, !value.is_null());
            let lo = regs.lo[r][i];
            match value {
                ScalarValue::Int64(x) => assert_eq!(lo as i64, x),
                ScalarValue::Float64(x) => assert_eq!(lo, x.to_bits()),
                ScalarValue::Decimal128(x, _, _) => {
                    assert_eq!(regs.wide_lane(r, i).to_i128(), x);
                }
                ScalarValue::Null(_) => {}
                _ => panic!("unexpected lane value {value:?}"),
            }
            row.hash(&mut checksum);
            value.hash(&mut checksum);
        }
        assert_eq!(mask, expected_mask);
    }
    assert_eq!(indices.next(), None);
    if super::enabled("GOOSE_BENCH_STATS") {
        eprintln!(
            "lane_ir {case:?} rows={rows} instructions={} registers={} hash={:016x}",
            program.insts.len(),
            program.num_regs(),
            checksum.finish()
        );
    }
    bencher.counter(ItemsCount::new(rows)).bench_local(|| {
        for base in (0..rows).step_by(TILE_LANES) {
            let mask = eval(base, &mut regs);
            black_box((&regs, mask));
        }
    });
}

#[derive(Clone, Copy, Debug)]
enum Projection {
    Single,
    Aliases,
    AllOutputs,
    SingleUseChain,
    InternalSum,
    Compare,
    CompareLiteral,
}

const PROJECTIONS: [Projection; 7] = [
    Projection::Single,
    Projection::Aliases,
    Projection::AllOutputs,
    Projection::SingleUseChain,
    Projection::InternalSum,
    Projection::Compare,
    Projection::CompareLiteral,
];

#[divan::bench(args = PROJECTIONS, sample_count = 25)]
fn materialize(bencher: Bencher, shape: Projection) {
    project::<true>(bencher, shape, None);
}

#[divan::bench(args = PROJECTIONS, sample_count = 25)]
fn whole_batch(bencher: Bencher, shape: Projection) {
    project::<false>(bencher, shape, None);
}

// Compare the two backends across batch sizes.
#[divan::bench_group(ignore)]
mod batch_size {
    use super::*;

    const ROWS: [usize; 10] = [65, 256, 512, 1024, 1536, 2048, 3072, 4096, 8192, 16384];

    #[divan::bench(args = ROWS, sample_count = 25)]
    fn materialize(bencher: Bencher, rows: usize) {
        project::<true>(bencher, Projection::AllOutputs, Some(rows));
    }

    #[divan::bench(args = ROWS, sample_count = 25)]
    fn whole_batch(bencher: Bencher, rows: usize) {
        project::<false>(bencher, Projection::AllOutputs, Some(rows));
    }
}

fn project<const LANES: bool>(bencher: Bencher, shape: Projection, rows: Option<usize>) {
    let nullable = matches!(shape, Projection::Single | Projection::Aliases);
    let (batch, _, sum) = input(Case::Dense, nullable, rows.unwrap_or_else(default_rows));
    let exprs = match shape {
        Projection::Single => vec![sum],
        Projection::Aliases => vec![sum; 8],
        Projection::SingleUseChain => vec![sum * lit(2i64)],
        Projection::Compare => {
            vec![col_ref(batch.schema.field(0)).lt(col_ref(batch.schema.field(1)))]
        }
        Projection::CompareLiteral => vec![col_ref(batch.schema.field(0)).eq(lit(10i64))],
        Projection::AllOutputs | Projection::InternalSum => {
            let mut outputs = vec![sum.clone() * lit(2i64), sum.clone() + lit(3i64)];
            if matches!(shape, Projection::AllOutputs) {
                outputs.insert(0, sum);
            }
            outputs
        }
    };
    let ty = match shape {
        Projection::Compare | Projection::CompareLiteral => DataType::Boolean,
        _ => DataType::Int64,
    };
    let output = Schema::from_fields(
        (0..exprs.len()).map(|i| Field::new(format!("out{i}"), ty.clone(), nullable)),
    );
    let op = ProjectOp::new_compiled(
        exprs,
        &batch.schema,
        Arc::new(output),
        OperatorMetrics::new_arc(),
    );
    let program = op.compiled.get().unwrap().as_ref().unwrap();
    let lanes = || {
        eval_lane_outputs(&op, &batch)
            .expect("expected lane execution")
            .unwrap()
    };
    let columns = || program.eval(&batch).unwrap();
    let run = || if LANES { lanes() } else { columns() };
    let expected = if LANES { columns() } else { lanes() };
    let pool = MemoryPool::new(1 << 20);
    // Some kernels transfer reservations to the evaluation scope until the batch ends.
    let scope = EvalMemoryScope::enter(pool.clone());
    let result = run();
    assert_eq!(result.len(), op.output_schema.len());
    assert_eq!(result.len(), expected.len());
    let mut buffers = HashSet::new();
    let mut checksum = DefaultHasher::new();
    for (actual, reference) in result.iter().zip(&expected) {
        buffers.insert(actual.storage_identity().unwrap());
        assert_eq!(actual.len(), batch.num_rows);
        for row in 0..batch.num_rows {
            let value = actual.get_scalar(row);
            assert_eq!(value, reference.get_scalar(row));
            value.hash(&mut checksum);
        }
    }
    if matches!(shape, Projection::Aliases) {
        assert_eq!(buffers.len(), 1);
    }
    if super::enabled("GOOSE_BENCH_STATS") {
        let backend = if LANES { "materialize" } else { "whole_batch" };
        let name = match rows {
            Some(n) => format!("batch_size {backend} {n}"),
            None => format!("{backend} {shape:?}"),
        };
        eprintln!(
            "lane_ir {name} rows={} buffers={} peak_bytes={} hash={:016x}",
            batch.num_rows,
            buffers.len(),
            pool.peak_bytes(),
            checksum.finish(),
        );
    }
    drop((expected, result, scope));
    assert_eq!(pool.reserved_bytes(), 0);
    bencher
        .counter(ItemsCount::new(batch.num_rows))
        .bench_local(|| {
            let _scope = EvalMemoryScope::enter(pool.clone());
            drop(black_box(run()));
        });
    assert_eq!(pool.reserved_bytes(), 0);
}

// Each sample owns one fresh driver, so the pool peak describes one batch.
#[divan::bench_group(sample_count = 25, sample_size = 1)]
mod aggregate {
    use std::collections::BTreeMap;

    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionContext;
    use goose_exec::HashAggMode;
    use goose_exec::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::HashAggExec;
    use goose_exec::test_utils::primitives::AggregateOutcome;
    use goose_exec::test_utils::primitives::lane_ir::aggregate_plan;
    use goose_ir::ScalarValue::Int64;
    use goose_ir::ScalarValue::Null;
    use goose_ir::count;
    use goose_ir::sum;
    use goose_test_kit::ResultPolicy;
    use goose_test_kit::comparison::compare_rows;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    use super::*;

    #[derive(Clone, Copy, Debug)]
    enum Keys {
        OneRepeated,
        OneUnique,
        TwoRepeated,
        TwoUnique,
    }

    const KEYS: [Keys; 4] = [
        Keys::OneRepeated,
        Keys::OneUnique,
        Keys::TwoRepeated,
        Keys::TwoUnique,
    ];

    #[divan::bench(args = KEYS)]
    fn tiles(bencher: Bencher, keys: Keys) {
        run::<true>(bencher, keys);
    }

    #[divan::bench(args = KEYS)]
    fn ordinary(bencher: Bencher, keys: Keys) {
        run::<false>(bencher, keys);
    }

    fn input(keys: Keys) -> (RowVector, Vec<Vec<ScalarValue>>) {
        let wide = matches!(keys, Keys::TwoRepeated | Keys::TwoUnique);
        let rows = default_rows();
        let groups = if matches!(keys, Keys::OneRepeated | Keys::TwoRepeated) {
            8
        } else {
            rows
        };
        let width = 1 + usize::from(wide);
        let fields = (0..width).map(|i| Field::new(format!("k{i}"), DataType::Int64, false));
        let schema = Schema::from_fields(fields.chain([Field::nullable("v", DataType::Int64)]));
        let mut cols = vec![Vec::new(); schema.len()];
        let mut expected = BTreeMap::<_, (i64, i64)>::new();
        for i in 0..rows {
            let gid = (i % groups) as i64;
            // Spread keys across the i64 domain. Both words contribute to group identity.
            let mut key = vec![Int64((if wide { gid / 4 } else { gid }) << 32)];
            if wide {
                key.push(Int64(gid % 4));
            }
            for (col, value) in cols.iter_mut().zip(&key) {
                col.push(value.clone());
            }
            let (n, total) = expected.entry(key).or_default();
            // Keep one repeated group all NULL while also scattering NULLs over other groups.
            cols[width].push(if i.is_multiple_of(8) || i.is_multiple_of(17) {
                Null(DataType::Int64)
            } else {
                let v = (i * 43 % 1024) as i64 - 512;
                *n += 1;
                *total += v + 1;
                Int64(v)
            });
        }
        assert_eq!(expected.len(), groups);
        let expected = expected
            .into_iter()
            .map(|(mut key, (n, total))| {
                key.push(Int64(n));
                key.push(if n == 0 {
                    Null(DataType::Int64)
                } else {
                    Int64(total)
                });
                key
            })
            .collect();
        (row_batch(&schema, &cols), expected)
    }

    fn run<const LANES: bool>(bencher: Bencher, keys: Keys) {
        let (batch, expected) = input(keys);
        let rows = batch.num_rows;
        let schema = &batch.schema;
        let width = schema.len() - 1;
        let arg = col_ref(schema.field(width)) + lit(1i64);
        let aggs = [count(arg.clone()), sum(arg)];
        let output = Arc::new(Schema::from_fields(
            schema.fields()[..width].iter().cloned().chain([
                Field::new("n", DataType::Int64, false),
                Field::nullable("s", DataType::Int64),
            ]),
        ));
        let prepare = |pool: &Arc<MemoryPool>| {
            Arc::new(
                HashAggExec::new(
                    schema.fields()[..width].iter().map(col_ref).collect(),
                    &aggs,
                    schema,
                    HashAggMode::Single,
                    output.clone(),
                    1,
                    OperatorMetrics::new_arc(),
                )
                .unwrap()
                .with_memory_pool(Some(pool)),
            )
        };
        let charge =
            |pool: &Arc<MemoryPool>| MemoryReservation::new(Some(pool.clone()), "grouping");
        let ingest =
            |agg: &HashAggExec, state: &mut _, batch: RowVector, budget: &mut MemoryReservation| {
                agg.ingest_driver_batch(state, &batch, Some(budget))
                    .unwrap();
                state.charge_to(budget).unwrap();
            };

        // Finalization checks complete results on a separate pool before timing.
        let check = MemoryPool::new(64 << 20);
        let agg = prepare(&check);
        let batches = if LANES {
            // A successful merge could have switched to the ordinary driver.
            let mut sink = agg.fused_sink(schema, check.clone()).expect("lane plan");
            sink.ingest(batch.clone(), None).unwrap();
            assert!(matches!(
                sink.finish().unwrap(),
                AggregateOutcome::Primitive(..)
            ));
            assert_eq!(check.reserved_bytes(), 0);
            let config = ExecutionConfig::default().with_num_drivers(1);
            let tables = Default::default();
            let ctx = ExecutionContext::local(&config, &tables).with_memory_pool(check.clone());
            agg.fused_merge(vec![batch.clone()], &ctx).unwrap()
        } else {
            let mut state = agg.new_driver_state();
            let mut budget = charge(&check);
            ingest(&agg, &mut state, batch.clone(), &mut budget);
            agg.finalize_parallel(vec![state], 1, rows).unwrap()
        };
        let mut actual = batches_to_rows(&batches);
        actual.sort_unstable();
        compare_rows(&expected, &actual, &ResultPolicy::ordered()).unwrap();
        drop(batches);
        assert_eq!(check.reserved_bytes(), 0);

        let pool = MemoryPool::new(64 << 20);
        let agg = prepare(&pool);
        let bencher = bencher.counter(ItemsCount::new(rows));
        if LANES {
            bencher
                .with_inputs(|| {
                    (
                        agg.fused_sink(schema, pool.clone()).expect("lane plan"),
                        Some(batch.clone()),
                    )
                })
                .bench_local_refs(|(sink, input)| {
                    let _scope = EvalMemoryScope::enter(pool.clone());
                    sink.ingest(input.take().unwrap(), None).unwrap();
                    black_box(sink);
                });
        } else {
            bencher
                .with_inputs(|| (agg.new_driver_state(), charge(&pool), Some(batch.clone())))
                .bench_local_refs(|(state, budget, input)| {
                    let _scope = EvalMemoryScope::enter(pool.clone());
                    ingest(&agg, state, input.take().unwrap(), budget);
                    black_box(state);
                });
        }
        assert_eq!(pool.reserved_bytes(), 0);
        if crate::enabled("GOOSE_BENCH_STATS") {
            let name = if LANES { "tiles" } else { "ordinary" };
            let (instructions, registers) = if LANES {
                let plan = aggregate_plan(&agg, schema).unwrap();
                (plan.program.insts.len(), plan.program.num_regs())
            } else {
                (0, 0)
            };
            let mut hash = DefaultHasher::new();
            actual.hash(&mut hash);
            eprintln!(
                "lane_ir aggregate {name} {keys:?} rows={rows} groups={} instructions={instructions} registers={registers} peak_bytes={} hash={:016x}",
                actual.len(),
                pool.peak_bytes(),
                hash.finish(),
            );
        }
    }
}

mod chain {
    use goose_exec::test_utils::operators::filter::FilterOp;
    use goose_exec::test_utils::primitives::fused_filter_project::ChainStep;
    use goose_exec::test_utils::primitives::fused_filter_project::FusedChainHarness;
    use goose_ir::GlobalContext;
    use goose_ir::col;
    use goose_test_kit::fixtures::batches_to_rows;

    use super::*;

    #[derive(Clone, Copy, Debug)]
    enum ChainShape {
        FilterProject,
        ProjectFilter,
        ProjectFilterProject,
        FilterProjectFilterProject,
    }

    const SHAPES: [ChainShape; 4] = [
        ChainShape::FilterProject,
        ChainShape::ProjectFilter,
        ChainShape::ProjectFilterProject,
        ChainShape::FilterProjectFilterProject,
    ];

    #[divan::bench(args = SHAPES)]
    fn fused(bencher: Bencher, shape: ChainShape) {
        run::<true>(bencher, shape);
    }

    #[divan::bench(args = SHAPES)]
    fn unfused(bencher: Bencher, shape: ChainShape) {
        run::<false>(bencher, shape);
    }

    fn make_batch(rows: usize) -> RowVector {
        let schema = Arc::new(Schema::from_fields([
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let mk = |mult: i64, offset: i64| {
            let vals: Vec<ScalarValue> = (0..rows)
                .map(|r| ScalarValue::Int64(((r as i64 * mult) % 1000) - offset))
                .collect();
            Vector::from_scalars(&DataType::Int64, &vals).unwrap()
        };
        RowVector::new(schema, vec![mk(37, 250), mk(53, 100), mk(19, 50)]).unwrap()
    }

    fn build_steps(shape: ChainShape, input_schema: &Arc<Schema>) -> Vec<ChainStep> {
        let mid_ab = Arc::new(Schema::from_fields([
            Field::new("p0", DataType::Int64, false),
            Field::new("p1", DataType::Int64, false),
            Field::new("c", DataType::Int64, false),
        ]));
        let out_2 = Arc::new(Schema::from_fields([
            Field::new("o0", DataType::Int64, false),
            Field::new("o1", DataType::Int64, false),
        ]));
        match shape {
            ChainShape::FilterProject => vec![
                ChainStep::Filter {
                    op: FilterOp::new_compiled(
                        binary(col("a"), BinaryOp::Gt, lit(0_i64)),
                        input_schema,
                        0.5,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Filter1".into(),
                },
                ChainStep::Project {
                    op: ProjectOp::new_compiled(
                        vec![
                            binary(col("a"), BinaryOp::Add, col("b")),
                            binary(col("b"), BinaryOp::Mul, col("c")),
                        ],
                        input_schema,
                        out_2,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Project1".into(),
                },
            ],
            ChainShape::ProjectFilter => vec![
                ChainStep::Project {
                    op: ProjectOp::new_compiled(
                        vec![
                            binary(col("a"), BinaryOp::Add, col("b")),
                            binary(col("b"), BinaryOp::Sub, col("c")),
                            col("c"),
                        ],
                        input_schema,
                        mid_ab.clone(),
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Project1".into(),
                },
                ChainStep::Filter {
                    op: FilterOp::new_compiled(
                        binary(col("p0"), BinaryOp::Gt, lit(400_i64)),
                        &mid_ab,
                        0.5,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Filter1".into(),
                },
            ],
            ChainShape::ProjectFilterProject => vec![
                ChainStep::Project {
                    op: ProjectOp::new_compiled(
                        vec![
                            binary(col("a"), BinaryOp::Add, col("b")),
                            binary(col("b"), BinaryOp::Sub, col("c")),
                            col("c"),
                        ],
                        input_schema,
                        mid_ab.clone(),
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Project1".into(),
                },
                ChainStep::Filter {
                    op: FilterOp::new_compiled(
                        binary(col("p0"), BinaryOp::Gt, lit(400_i64)),
                        &mid_ab,
                        0.5,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Filter1".into(),
                },
                ChainStep::Project {
                    op: ProjectOp::new_compiled(
                        vec![
                            binary(col("p0"), BinaryOp::Mul, lit(2_i64)),
                            binary(col("p1"), BinaryOp::Add, col("c")),
                        ],
                        &mid_ab,
                        out_2,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Project2".into(),
                },
            ],
            ChainShape::FilterProjectFilterProject => vec![
                ChainStep::Filter {
                    op: FilterOp::new_compiled(
                        binary(col("a"), BinaryOp::Gt, lit(0_i64)),
                        input_schema,
                        0.5,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Filter1".into(),
                },
                ChainStep::Project {
                    op: ProjectOp::new_compiled(
                        vec![
                            binary(col("a"), BinaryOp::Add, col("b")),
                            binary(col("b"), BinaryOp::Sub, col("c")),
                            col("c"),
                        ],
                        input_schema,
                        mid_ab.clone(),
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Project1".into(),
                },
                ChainStep::Filter {
                    op: FilterOp::new_compiled(
                        binary(col("p0"), BinaryOp::Gt, lit(400_i64)),
                        &mid_ab,
                        0.5,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Filter2".into(),
                },
                ChainStep::Project {
                    op: ProjectOp::new_compiled(
                        vec![
                            binary(col("p0"), BinaryOp::Mul, lit(2_i64)),
                            binary(col("p1"), BinaryOp::Add, col("c")),
                        ],
                        &mid_ab,
                        out_2,
                        OperatorMetrics::new_arc(),
                    ),
                    name: "Project2".into(),
                },
            ],
        }
    }

    fn eval_unfused(steps: &[ChainStep], mut batch: RowVector) -> Option<RowVector> {
        for step in steps {
            match step {
                ChainStep::Filter { op, .. } => batch = op.process(batch).unwrap()?,
                ChainStep::Project { op, .. } => batch = op.process(batch).unwrap(),
            }
        }
        Some(batch)
    }

    fn run<const FUSED: bool>(bencher: Bencher, shape: ChainShape) {
        let host = GlobalContext::isolated().build();
        let _guard = host.enter();
        let batch = make_batch(default_rows());
        let rows = batch.num_rows;
        let schema = &batch.schema;

        let unfused_steps = build_steps(shape, schema);
        let fused_op =
            FusedChainHarness::try_compile(schema.clone(), build_steps(shape, schema), host)
                .expect("chain shape must fuse");

        let expected = eval_unfused(&unfused_steps, batch.clone()).expect("non-empty output");
        let actual = fused_op
            .process(batch.clone())
            .unwrap()
            .expect("non-empty fused output");
        assert_eq!(batches_to_rows(&[actual]), batches_to_rows(&[expected]));

        let pool = MemoryPool::new(64 << 20);
        let bencher = bencher.counter(ItemsCount::new(rows));
        if FUSED {
            bencher.bench_local(|| {
                let _scope = EvalMemoryScope::enter(pool.clone());
                black_box(fused_op.process(batch.clone()).unwrap())
            });
        } else {
            bencher.bench_local(|| {
                let _scope = EvalMemoryScope::enter(pool.clone());
                black_box(eval_unfused(&unfused_steps, batch.clone()))
            });
        }
        assert_eq!(pool.reserved_bytes(), 0);
        if crate::enabled("GOOSE_BENCH_STATS") {
            let name = if FUSED { "fused" } else { "unfused" };
            let (insts, regs) = fused_op.program_stats();
            eprintln!(
                "lane_ir chain {name} {shape:?} rows={rows} insts={insts} regs={regs} peak_bytes={}",
                pool.peak_bytes(),
            );
        }
    }
}

#[divan::bench_group(sample_count = 15, sample_size = 1)]
mod q01_decimal {
    use goose_exec::HashAggMode;
    use goose_exec::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::HashAggExec;
    use goose_exec::test_utils::primitives::AggregateOutcome;
    use goose_exec::test_utils::primitives::lane_ir::aggregate_plan;
    use goose_ir::AggFunc;
    use goose_ir::count_star;
    use goose_test_kit::ResultPolicy;
    use goose_test_kit::comparison::compare_rows;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_vector::FlatVector;

    use super::*;

    #[derive(Clone, Copy, Debug)]
    enum Q01Shape {
        DictDec64,
        DictDec128,
        FlatDec64,
        GlobalDec64,
    }

    const SHAPES: [Q01Shape; 4] = [
        Q01Shape::DictDec64,
        Q01Shape::DictDec128,
        Q01Shape::FlatDec64,
        Q01Shape::GlobalDec64,
    ];

    #[divan::bench(args = SHAPES)]
    fn tiles(bencher: Bencher, shape: Q01Shape) {
        run::<true>(bencher, shape);
    }

    #[divan::bench(args = SHAPES)]
    fn ordinary(bencher: Bencher, shape: Q01Shape) {
        run::<false>(bencher, shape);
    }

    fn build_q01_batch(shape: Q01Shape, rows: usize) -> RowVector {
        let schema = Arc::new(Schema::from_fields([
            Field::new("l_returnflag", DataType::Utf8, false),
            Field::new("l_linestatus", DataType::Utf8, false),
            Field::new("l_quantity", DataType::Decimal(15, 2), false),
            Field::new("l_extendedprice", DataType::Decimal(15, 2), false),
            Field::new("l_discount", DataType::Decimal(15, 2), false),
            Field::new("l_tax", DataType::Decimal(15, 2), false),
        ]));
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
        // Realistic Q01 4-group distribution: (A,F), (N,F), (N,O), (R,F).
        let rf_idx = AlignedBuffer::from_fn(rows, |i| match i & 3 {
            0 => 0u32,
            1 => 2u32,
            _ => 1u32,
        });
        let ls_idx = AlignedBuffer::from_fn(rows, |i| if (i & 3) == 3 { 1u32 } else { 0u32 });
        let rf_dict = Vector::from_dictionary(rf_idx, rf_vals, None).unwrap();
        let ls_dict = Vector::from_dictionary(ls_idx, ls_vals, None).unwrap();
        let (rf, ls) = if matches!(shape, Q01Shape::FlatDec64) {
            (
                Vector::Flat(rf_dict.to_flat()),
                Vector::Flat(ls_dict.to_flat()),
            )
        } else {
            (rf_dict, ls_dict)
        };

        let make_dec = |f: fn(usize) -> i64| -> Vector {
            if matches!(shape, Q01Shape::DictDec128) {
                Vector::Flat(FlatVector::Decimal128 {
                    values: AlignedBuffer::from_fn(rows, |i| i128::from(f(i))),
                    precision: 15,
                    scale: 2,
                    nulls: None,
                })
            } else {
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_fn(rows, f),
                    nulls: None,
                })
            }
        };
        let qty = make_dec(|i| ((i % 50) as i64 + 1) * 100);
        let ep = make_dec(|i| (((i * 37) % 100_000) as i64 + 900) * 100);
        let disc = make_dec(|i| (i % 11) as i64);
        let tax = make_dec(|i| (i % 9) as i64);
        RowVector::new(schema, vec![rf, ls, qty, ep, disc, tax]).unwrap()
    }

    fn q01_aggs(schema: &Schema) -> (Vec<Expr>, Arc<Schema>) {
        let dec15 = DataType::Decimal(15, 2);
        let one = lit(ScalarValue::Decimal128(100, 15, 2));
        let one_minus_d_dt =
            goose_ir::decimal::arithmetic_type(&dec15, BinaryOp::Sub, &dec15).unwrap();
        let one_minus_d = Expr::BinaryExpr {
            left: Box::new(one.clone()),
            op: BinaryOp::Sub,
            right: Box::new(col_ref(schema.field(4))),
            data_type: one_minus_d_dt.clone(),
        };
        let one_plus_t_dt =
            goose_ir::decimal::arithmetic_type(&dec15, BinaryOp::Add, &dec15).unwrap();
        let one_plus_t = Expr::BinaryExpr {
            left: Box::new(one),
            op: BinaryOp::Add,
            right: Box::new(col_ref(schema.field(5))),
            data_type: one_plus_t_dt.clone(),
        };
        let disc_price_dt =
            goose_ir::decimal::arithmetic_type(&dec15, BinaryOp::Mul, &one_minus_d_dt).unwrap();
        let disc_price = Expr::BinaryExpr {
            left: Box::new(col_ref(schema.field(3))),
            op: BinaryOp::Mul,
            right: Box::new(one_minus_d),
            data_type: disc_price_dt.clone(),
        };
        let charge_dt =
            goose_ir::decimal::arithmetic_type(&disc_price_dt, BinaryOp::Mul, &one_plus_t_dt)
                .unwrap();
        let charge = Expr::BinaryExpr {
            left: Box::new(disc_price.clone()),
            op: BinaryOp::Mul,
            right: Box::new(one_plus_t),
            data_type: charge_dt.clone(),
        };
        let agg = |func: AggFunc, arg: Expr, out_dt: DataType| Expr::Aggregate {
            func,
            args: vec![arg],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: out_dt,
            ignore_nulls: false,
            limit: None,
        };
        let sum_qty_dt = DataType::Decimal(38, 2);
        let sum_dp_dt = DataType::Decimal(38, 4);
        let sum_ch_dt = DataType::Decimal(38, 6);
        let avg_dt = DataType::Float64;
        let aggs = vec![
            agg(AggFunc::Sum, col_ref(schema.field(2)), sum_qty_dt.clone()),
            agg(AggFunc::Sum, col_ref(schema.field(3)), sum_qty_dt.clone()),
            agg(AggFunc::Sum, disc_price, sum_dp_dt.clone()),
            agg(AggFunc::Sum, charge, sum_ch_dt.clone()),
            agg(AggFunc::Avg, col_ref(schema.field(2)), avg_dt.clone()),
            agg(AggFunc::Avg, col_ref(schema.field(3)), avg_dt.clone()),
            agg(AggFunc::Avg, col_ref(schema.field(4)), avg_dt.clone()),
            count_star(),
        ];
        let out_fields = vec![
            Field::nullable("sum_qty", sum_qty_dt.clone()),
            Field::nullable("sum_base_price", sum_qty_dt),
            Field::nullable("sum_disc_price", sum_dp_dt),
            Field::nullable("sum_charge", sum_ch_dt),
            Field::nullable("avg_qty", avg_dt.clone()),
            Field::nullable("avg_price", avg_dt.clone()),
            Field::nullable("avg_disc", avg_dt),
            Field::new("count_order", DataType::Int64, false),
        ];
        (aggs, Arc::new(Schema::new(out_fields)))
    }

    fn run<const LANES: bool>(bencher: Bencher, shape: Q01Shape) {
        let rows_per_batch = if crate::smoke() { TILE_LANES + 1 } else { 4096 };
        let batches = if crate::smoke() { 2 } else { 64 };
        let batch = build_q01_batch(shape, rows_per_batch);
        let schema = &batch.schema;
        let (aggs, agg_fields) = q01_aggs(schema);
        let global = matches!(shape, Q01Shape::GlobalDec64);
        let group_exprs = if global {
            vec![]
        } else {
            vec![col_ref(schema.field(0)), col_ref(schema.field(1))]
        };
        let mut out_fields = Vec::new();
        if !global {
            out_fields.push(schema.field(0).clone());
            out_fields.push(schema.field(1).clone());
        }
        out_fields.extend(agg_fields.fields().iter().cloned());
        let output = Arc::new(Schema::new(out_fields));

        let prepare = |pool: &Arc<MemoryPool>| {
            Arc::new(
                HashAggExec::new(
                    group_exprs.clone(),
                    &aggs,
                    schema,
                    HashAggMode::Single,
                    output.clone(),
                    1,
                    OperatorMetrics::new_arc(),
                )
                .unwrap()
                .with_memory_pool(Some(pool)),
            )
        };
        let charge = |pool: &Arc<MemoryPool>| MemoryReservation::new(Some(pool.clone()), "q01");

        // Validate exact row parity between tiles and ordinary before timing.
        let check = MemoryPool::new(64 << 20);
        let agg = prepare(&check);
        let mut sink = agg.fused_sink(schema, check.clone()).expect("lane plan");
        for _ in 0..batches {
            sink.ingest(batch.clone(), None).unwrap();
        }
        assert!(matches!(
            sink.finish().unwrap(),
            AggregateOutcome::Primitive(..)
        ));
        let mut ord_state = agg.new_driver_state();
        let mut ord_budget = charge(&check);
        for _ in 0..batches {
            agg.ingest_driver_batch(&mut ord_state, &batch, Some(&mut ord_budget))
                .unwrap();
            ord_state.charge_to(&mut ord_budget).unwrap();
        }
        let mut expected = batches_to_rows(
            &agg.finalize_parallel(vec![ord_state], 1, rows_per_batch)
                .unwrap(),
        );
        expected.sort_unstable();
        let config = goose_exec::ExecutionConfig::default().with_num_drivers(1);
        let tables = Default::default();
        let ctx =
            goose_exec::ExecutionContext::local(&config, &tables).with_memory_pool(check.clone());
        let mut actual =
            batches_to_rows(&agg.fused_merge(vec![batch.clone(); batches], &ctx).unwrap());
        actual.sort_unstable();
        compare_rows(&expected, &actual, &ResultPolicy::ordered()).unwrap();

        let pool = MemoryPool::new(64 << 20);
        let agg = prepare(&pool);
        let total_rows = rows_per_batch * batches;
        let bencher = bencher.counter(ItemsCount::new(total_rows));
        if LANES {
            bencher
                .with_inputs(|| agg.fused_sink(schema, pool.clone()).expect("lane plan"))
                .bench_local_refs(|sink| {
                    let _scope = EvalMemoryScope::enter(pool.clone());
                    for _ in 0..batches {
                        sink.ingest(batch.clone(), None).unwrap();
                    }
                    black_box(sink);
                });
        } else {
            bencher
                .with_inputs(|| (agg.new_driver_state(), charge(&pool)))
                .bench_local_refs(|(state, budget)| {
                    let _scope = EvalMemoryScope::enter(pool.clone());
                    for _ in 0..batches {
                        agg.ingest_driver_batch(state, &batch, Some(budget))
                            .unwrap();
                        state.charge_to(budget).unwrap();
                    }
                    black_box(state);
                });
        }
        assert_eq!(pool.reserved_bytes(), 0);
        if crate::enabled("GOOSE_BENCH_STATS") {
            let name = if LANES { "tiles" } else { "ordinary" };
            let (insts, regs) = if LANES {
                let plan = aggregate_plan(&agg, schema).unwrap();
                (plan.program.insts.len(), plan.program.num_regs())
            } else {
                (0, 0)
            };
            let mut hash = DefaultHasher::new();
            actual.hash(&mut hash);
            eprintln!(
                "lane_ir q01_decimal {name} {shape:?} rows={total_rows} groups={} insts={insts} regs={regs} peak_bytes={} hash={:016x}",
                actual.len(),
                pool.peak_bytes(),
                hash.finish(),
            );
        }
    }
}
