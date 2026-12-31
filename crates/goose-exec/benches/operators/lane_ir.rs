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

//! Checked DAG lowering, CPU tile execution and projection materialization.
//! Compare the direct register output to the ordinary evaluator before timing.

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
use goose_exec::test_utils::primitives::span::Wide128;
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
                    assert_eq!(
                        Wide128 {
                            lo,
                            hi: regs.hi[r][i]
                        }
                        .to_i128(),
                        x
                    );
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
